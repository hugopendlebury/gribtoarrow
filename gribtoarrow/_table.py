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
Zarr grids and ``cells="centre"`` only, unless the Parquet metadata of the export (`_gridmeta`) or ``grid_shape=``
gives its ``(Nj, Ni)`` shape: then it is a 2-D grid like the curvilinear Zarr ones (``"touched"`` / ``"fraction"``, the
2-D tolerance). The metadata also holds each grid's earth radius and each message's ``forecast_date`` / ``modelNo``.

Only the columns the pipeline needs are read (see `_table_requirements`): what the user asked of the reader (its
configuring calls, ``where``, ``keep``, the terminal call) is checked against the schema of the table, before any data
is read, and only the columns it uses are scanned from Parquet or selected from a table. The rows are pruned too: the
``where`` conditions become a filter of the scan (`_table_scan`), a normalized export read for locations or shapes reads the
points they need, and a big dataset (or an ordered stream) is read a window of fields at a time (`_State` holds the fields
of one read, `TableField` the state it belongs to). Otherwise the table is held in memory (one `pyarrow.Table`). A table
needs no value column: without one the results have no ``value``.
"""

from __future__ import annotations

import concurrent.futures
import contextlib
import datetime
import functools
import inspect
import numbers
import os
import threading
import urllib.parse
from collections.abc import Generator, Iterator, Mapping, Sequence
from typing import Any

import pyarrow as pa
import pyarrow.compute as _pc
import pyarrow.dataset as _pads
import pyarrow.parquet as _pq

from . import (
    _gridmeta,
    _height_correction,
    _longitudes,
    _missing,
    _parquet,
    _table_scan,
    _variables,
    _zarr_locations,
)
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
from ._missing import Missing
from ._names import ColumnNames
from ._reader import (
    _ID_FIELDS,
    _SELECTORS,
    _BaseReader,
    _prepend_identity,
    _to_table,
    _view_to_plain,
)
from ._table_requirements import (
    IDENTITY,
    REQUIREMENTS,
    ROLES,
    CheckRow,
    Need,
    TableCheck,
    needs_for,
    role_of,
)
from ._variables import VariableNames

__all__ = ["TableCheck", "TableField", "TableReader", "export_grids", "open_table"]

#: pyarrow.compute functions are generated at import time, which the type checkers can not see
pc: Any = _pc

#: the rows of a Parquet dataset from which on a pass streams (a window of fields at a time) instead of reading it whole,
#: and the rows of a window (a field is never split: a window holds at least one)
_STREAM_ROWS = 10_000_000
_WINDOW_ROWS = 1_000_000


def _snapshot(wanted: Any) -> Any:
    """The value of a ``where`` condition as it is when the call is made (a list the caller changes later is not)."""
    if isinstance(wanted, list):
        return list(wanted)
    if isinstance(wanted, set):
        return frozenset(wanted)
    return wanted


#: the identifying columns by role, each with the names it is looked for under (see `_table_requirements`)
_IDENTITY = IDENTITY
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


def _located_carried(table: pa.Table, extra: pa.Table | None) -> pa.Table:
    """``table`` with the ``keep=`` columns ``extra`` appended (a name which is already a column is an error)."""
    if extra is None:
        return table
    for name in extra.column_names:
        if name in table.column_names:
            raise ValueError(f"keep= column {name!r} is already a column of the result: rename it in the source table")
        table = table.append_column(name, extra.column(name))
    return table


#: the roles of a field which the mapping of a wide table can give (the mapping is the user's: nothing is guessed)
_MAPPABLE = (
    "variable",
    "parameter_id",
    "level",
    "level_type",
    "step",
    "start_step",
    "valid_time",
    "reference_time",
    "member",
    "units",
)


def _parse_variables(variables: Any) -> dict[str, dict[str, Any]]:
    """``variables=`` as column -> {role: value}: a string is the variable name; a mapping gives any of the roles
    (by role or column name: ``variable`` / ``shortName``, ``level_type`` / ``typeOfLevel`` ...); the variable
    defaults to the name of the column."""
    if variables is None:
        return {}
    if not isinstance(variables, Mapping):
        raise TypeError(f"variables must be a mapping of column -> variable name or metadata, got {variables!r}")
    if not variables:
        raise ValueError("variables needs at least one column to map")
    parsed: dict[str, dict[str, Any]] = {}
    for column, given in variables.items():
        if isinstance(given, str):
            spec = {"variable": given}
        elif isinstance(given, Mapping):
            spec = {}
            for key, value in given.items():
                role = "units" if key == "units" else role_of(str(key))
                if role not in _MAPPABLE:
                    raise ValueError(
                        f"variables= {column!r}: unknown key {key!r} (the keys are: {', '.join(_MAPPABLE)}, or the "
                        "column names of those roles, such as shortName and typeOfLevel)"
                    )
                assert role is not None
                if isinstance(value, datetime.datetime) and value.tzinfo is not None:
                    value = value.astimezone(datetime.timezone.utc).replace(tzinfo=None)
                spec[role] = value
            spec.setdefault("variable", str(column))
        else:
            raise TypeError(f"variables= {column!r} must be a variable name or a mapping of metadata, got {given!r}")
        parsed[str(column)] = spec
    seen: dict[str, str] = {}
    for column, spec in parsed.items():
        key = repr(sorted(spec.items()))
        if key in seen:
            raise ValueError(
                f"variables= maps both {seen[key]!r} and {column!r} to the same field ({spec}): "
                "give them different variables or levels"
            )
        seen[key] = column
    return parsed


def _check_grid_shape(grid_shape: Any) -> tuple[int, int] | None:
    """``grid_shape=`` as ``(nj, ni)``: two positive integers."""
    if grid_shape is None:
        return None
    try:
        values = list(grid_shape)
    except TypeError:
        values = []
    if (
        len(values) != 2
        or isinstance(grid_shape, (str, bytes))
        or any(isinstance(v, bool) or not isinstance(v, numbers.Integral) or v < 1 for v in values)
    ):
        raise ValueError(f"grid_shape must be (nj, ni): two positive integers, got {grid_shape!r}")
    return (int(values[0]), int(values[1]))


def _as_int(column: pa.ChunkedArray) -> pa.Array:
    """An integer column (a dictionary of integers too) as one int64 array."""
    return _combined(_plain(column)).cast(pa.int64())


def _combined(column: pa.ChunkedArray) -> pa.Array:
    if column.num_chunks == 1:
        return column.chunk(0)
    return column.combine_chunks() if column.num_chunks else pa.array([], column.type)


#: the names of the columns of the results, which a ``keep=`` column can not take
_RESERVED = {
    *_ID_FIELDS,
    colnames.GRID_LATITUDE,
    colnames.GRID_LONGITUDE,
    colnames.GRID_VALUE,
    colnames.LATITUDE,
    colnames.LONGITUDE,
    colnames.VALUE,
    colnames.NEAREST_LATITUDE,
    colnames.NEAREST_LONGITUDE,
    colnames.LOCATION_LATITUDE,
    colnames.LOCATION_LONGITUDE,
    "parameterId",
    "modelNo",
    "forecast_date",
    "datetime",
    "distance",
    "rank",
    "surrogate_key",
    "shape_id",
    "shape",
    "fraction",
    "timezone",
    "local_datetime",
    "geometry",
    "h3",
}


def _plain(column: pa.ChunkedArray) -> pa.ChunkedArray:
    """A dictionary column as its values (a field's identity is compared by value, whatever the encoding)."""
    if pa.types.is_dictionary(column.type):
        return column.cast(column.type.value_type)
    return column


# ---------------------------------------------------------------------------------------------------------------------
# the input
# ---------------------------------------------------------------------------------------------------------------------


def _hive_type(values: list[str], key: str = "") -> pa.DataType:
    """The type hive discovery infers for the values of a directory name key: int32 / int64, double or string; a
    timestamp for the key of a time role (``forecast_date``, ``datetime`` ...) whose values are all times, which
    ``to_parquet(partition_by=["forecast_date"])`` writes."""
    if role_of(key) in ("reference_time", "valid_time"):
        try:
            for v in values:
                datetime.datetime.fromisoformat(v)
        except ValueError:
            pass
        else:
            return pa.timestamp("us")
    try:
        ints = [int(v) for v in values]
    except ValueError:
        pass
    else:
        return pa.int32() if all(-(2**31) <= i < 2**31 for i in ints) else pa.int64()
    try:
        [float(v) for v in values]
    except ValueError:
        return pa.string()
    return pa.float64()


def _with_stored_keys(dataset: _pads.Dataset) -> _pads.Dataset:
    """A single file of a partitioned export, read on its own: its partition keys are not columns of the file but are
    kept in its metadata (`_parquet.PARTITION_TABLE`); they become columns again, with their exact types."""
    keys = _parquet.partition_keys(dataset.schema.metadata)
    if keys is None or keys.num_rows != 1:
        return dataset
    missing = [name for name in keys.column_names if name not in dataset.schema.names]
    if not missing:
        return dataset
    table = dataset.to_table()
    for name in missing:
        value = keys.column(name)
        table = table.append_column(name, pa.repeat(value[0], table.num_rows).cast(value.type))
    return _pads.dataset(table)


def _open_path(path: str) -> _pads.Dataset:
    """A Parquet file or directory as a dataset. A directory may be hive partitioned; the partition columns may also be
    in the files (older ``to_parquet(partition_by=...)`` exports kept them as dictionaries; now only the directory names
    hold them), in which case the files' own columns are used and the directory names add the columns the files lack."""
    plain = _pads.dataset(path, format="parquet")
    if not os.path.isdir(path):
        return _with_stored_keys(plain)
    # the partition keys of the directory names (``key=value``); those the files lack are read from the names
    keys: dict[str, list[str]] = {}
    for file in plain.files:
        for part in os.path.relpath(os.path.dirname(file), path).split(os.sep):
            key, equal, value = part.partition("=")
            if equal and key not in plain.schema.names:
                keys.setdefault(key, []).append(urllib.parse.unquote(value))
    if not keys:
        return plain
    extra = pa.schema([pa.field(k, _hive_type(values, k)) for k, values in keys.items()])
    schema = pa.unify_schemas([plain.schema, extra])
    return _pads.dataset(path, format="parquet", schema=schema, partitioning=_pads.partitioning(extra, flavor="hive"))


def _footer(path: str, filesystem: Any) -> Mapping[bytes, bytes] | None:
    try:
        return _pq.read_metadata(path, filesystem=filesystem).metadata
    except Exception:  # noqa: BLE001 - a file which can not be read is the scan's error, not the metadata's
        return None


def _footers(dataset: _pads.FileSystemDataset) -> list[Mapping[bytes, bytes] | None]:
    """The key-value metadata of every file of a dataset, read from the footers."""
    files = list(dataset.files)
    if len(files) < 8:
        return [_footer(f, dataset.filesystem) for f in files]
    with concurrent.futures.ThreadPoolExecutor(min(8, len(files))) as pool:
        return list(pool.map(lambda f: _footer(f, dataset.filesystem), files))


def _scan(dataset: _pads.Dataset, columns: list[str]) -> pa.Table:
    """The ``columns`` of a dataset (a Parquet scan reads only those)."""
    return dataset.to_table(columns=columns)


_NORMALIZED = ("grid", "values")
#: the columns which tie the values of the normalized layout to its grids
_GRID_KEYS = ("grid_id", "point")


def _normalized_dirs(source: Any) -> tuple[str, str] | None:
    """The ``grid/`` and ``values/`` directories of a normalized export (``to_parquet(layout="normalized")``), or None
    if ``source`` is not a directory holding both."""
    if not isinstance(source, (str, os.PathLike)):
        return None
    path = os.fspath(source)
    if not isinstance(path, str) or not os.path.isdir(path):
        return None
    grid, values = (os.path.join(path, name) for name in _NORMALIZED)
    has_grid, has_values = os.path.isdir(grid), os.path.isdir(values)
    if has_grid != has_values:
        # half a normalized export: read as a long table it would give coordinates without values (or values
        # without coordinates), silently
        present, absent = ("grid/", "values/") if has_grid else ("values/", "grid/")
        raise ValueError(
            f"{path!r} has {present} but no {absent}: a normalized export (to_parquet(layout='normalized')) needs both"
        )
    return (grid, values) if has_grid else None


def _dataset_of(source: Any) -> _pads.Dataset:
    """Anything table-like as a dataset (a path or dataset as it is, so that its columns can be pruned; the rest read
    whole)."""
    if isinstance(source, (str, os.PathLike)):
        return _open_path(os.fspath(source))
    if isinstance(source, _pads.Dataset):
        return source
    return _pads.dataset(_table_like(source))


def _table_like(source: Any) -> pa.Table:
    """Anything table-like (a path, a dataset, a reader, a table, an object with ``__arrow_c_stream__``) as a table."""
    if isinstance(source, (str, os.PathLike)):
        return _open_path(os.fspath(source)).to_table()
    if isinstance(source, _pads.Dataset):
        return source.to_table()
    if isinstance(source, _pads.Scanner):
        return source.to_table()
    if isinstance(source, pa.RecordBatchReader):
        return source.read_all()
    return _to_table(source)


def export_grids(source: Any) -> pa.Table:
    """
    The grid table of an export, made from the key-value metadata of its files (`to_parquet` writes it): the table
    which ``TableReader(..., grids=...)`` and ``open_table(..., grids=...)`` take, ready to load into a database next
    to the data.

    Parameters
    ----------
    source : str, os.PathLike, pyarrow.dataset.Dataset or pyarrow.Table
        An export: a Parquet file or directory (long, partitioned, or normalized), a dataset, or a table with the
        metadata in its schema.

    Returns
    -------
    pyarrow.Table
        One row per grid, with the columns ``grid_id`` (int64: only for a normalized export), ``key`` (the md5 of the
        coordinates, for a long table), ``gridType`` (string), ``Ni``, ``Nj`` (int64) and ``radius_km`` (float64), null
        where unknown. Entries of files which disagree about a grid are merged field by field (a field they disagree on
        is null). An export without metadata gives an empty table.

    Examples
    --------
    >>> grids = gribtoarrow.export_grids("export/")  # doctest: +SKIP
    >>> gribtoarrow.open_table(query_result, grids=grids).with_shapes("regions.shp", cells="touched")  # doctest: +SKIP
    """
    return _gridmeta.TableMetadata(_Source(source).metadata_parts()).grid_table()


def _batches_of(
    dataset: _pads.Dataset, columns: Sequence[str], expression: Any = None, rows: int | None = None
) -> Iterator[pa.RecordBatch]:
    """The rows of a dataset in order, as batches of ``columns`` (those of the rows ``expression`` keeps). With ``rows``
    the scan reads ahead little: batches of at most that many rows, decoded by the consuming thread as they are asked for
    (a scan with threads decodes ahead of a slow consumer without bound: the memory of a stream is a window, not the
    table)."""
    if rows is None:
        if expression is not None:
            dataset = dataset.filter(expression)
        return iter(dataset.scanner(columns=list(columns)).to_batches())
    options: dict[str, Any] = {}
    if getattr(dataset, "format", None) is not None and dataset.format.default_extname == "parquet":
        # no buffering ahead of whole files: a row group at a time
        options["fragment_scan_options"] = getattr(_pads, "ParquetFragmentScanOptions")(pre_buffer=False)
    size = max(1, min(rows, 131_072))
    if "fragment_scan_options" in options and hasattr(dataset, "get_fragments"):
        return _row_group_batches(dataset, list(columns), expression, size, options)
    if expression is not None:
        dataset = dataset.filter(expression)
    scanner = dataset.scanner(
        columns=list(columns), batch_size=size, batch_readahead=2, fragment_readahead=1, use_threads=False, **options
    )
    return iter(scanner.to_batches())


def _row_group_batches(
    dataset: _pads.Dataset, columns: list[str], expression: Any, size: int, options: dict[str, Any]
) -> Iterator[pa.RecordBatch]:
    """The batches of a Parquet dataset one row group at a time, in order: nothing of the next row group (or file) is read
    before the consumer asks for it. A scanner over the whole dataset reads ahead of a slow consumer by an amount which
    depends on the machine (a CI runner once held two files of a stream, 20 MB against 2.5 MB), so the memory of a stream
    would not be a window."""
    for fragment in dataset.get_fragments(filter=expression):
        for group in fragment.split_by_row_group(filter=expression, schema=dataset.schema):
            yield from group.to_batches(
                schema=dataset.schema, columns=columns, filter=expression, batch_size=size, batch_readahead=1, use_threads=False, **options
            )


class _Source:
    """The input before it is read: its schema (known without reading data) and the means to read some of its columns.

    A path, a dataset and a table can be read again for other columns, with the rows of an expression only. A one-shot
    input (a record batch reader, a scanner) can not: it is read whole the first time, and kept, unless it is streamed
    (``stream=True``: rows grouped by field), when it is read in one pass and then gone.

    ``scans`` counts the scans of data made, ``rows_read`` the rows the reading scans delivered and ``index_rows`` the
    rows of the scans which only read the identifying columns (which fields there are)."""

    def __init__(self, source: Any, stream: bool | None = None) -> None:
        self._dataset: _pads.Dataset | None = None
        self._table: pa.Table | None = None
        self._once: Any = None  # a one-shot input not read yet
        self._spent = False  # a one-shot input which was streamed
        self.scans = 0
        self.rows_read = 0
        self.index_rows = 0
        if isinstance(source, (str, os.PathLike)):
            source = _open_path(os.fspath(source))
        if isinstance(source, _pads.Dataset):
            self._dataset = source
            self.schema = source.schema
        elif isinstance(source, _pads.Scanner):
            self._once, self.schema = source, source.projected_schema
        elif isinstance(source, pa.RecordBatchReader):
            self._once, self.schema = source, source.schema
        elif (
            stream
            and not isinstance(source, (pa.Table, pa.RecordBatch))
            and hasattr(source, "__arrow_c_stream__")
        ):
            self._once = pa.RecordBatchReader.from_stream(source)
            self.schema = _view_to_plain(self._once.schema.empty_table()).schema
        else:
            self._table = _to_table(source)
            self.schema = self._table.schema

    @property
    def names(self) -> list[str]:
        return list(self.schema.names)

    @property
    def is_once(self) -> bool:
        """A one-shot input which was not read (or streamed) yet."""
        return self._once is not None or self._spent

    @property
    def dataset(self) -> _pads.Dataset | None:
        return self._dataset

    def metadata_parts(self) -> list[Mapping[bytes, bytes] | None]:
        """The key-value metadata of the source: of each Parquet file of a path or dataset (the footers only, no data
        page), else of the schema of the table or stream."""
        dataset = self._dataset
        if isinstance(dataset, _pads.FileSystemDataset) and dataset.format.default_extname == "parquet":
            return _footers(dataset)
        return [self.schema.metadata]

    def _gone(self) -> RuntimeError:
        return RuntimeError(
            "the stream was read already: a stream read with stream=True is consumed by one pass over the reader; "
            "pass a source which can be read again (a path, a dataset, a table) for more"
        )

    def _materialise(self) -> None:
        if self._spent:
            raise self._gone()
        if self._once is not None:
            once, self._once = self._once, None
            self._table = once.to_table() if isinstance(once, _pads.Scanner) else once.read_all()
            self._table = _view_to_plain(self._table)
            self.schema = self._table.schema

    def read(self, wanted: Sequence[str], expression: Any = None) -> pa.Table:
        """The columns ``wanted`` (those the input has) of the rows ``expression`` keeps, as one chunk each."""
        keep = [n for n in self.schema.names if n in set(wanted)]
        self._materialise()
        self.scans += 1
        if self._table is not None:
            table = self._table.select(keep)
            if expression is not None:
                table = table.filter(expression)
        else:
            assert self._dataset is not None
            table = _scan(self._dataset if expression is None else self._dataset.filter(expression), keep)
        self.rows_read += table.num_rows
        return table.combine_chunks()

    def _index_batches(self, columns: Sequence[str], expression: Any) -> Iterator[pa.RecordBatch]:
        """The batches of an identity scan (counted as one, its rows as ``index_rows``)."""
        self._materialise()
        self.scans += 1
        if self._table is not None:
            table = self._table.select(list(columns))
            if expression is not None:
                table = table.filter(expression)
            batches: Iterator[pa.RecordBatch] = iter(table.to_batches())
        else:
            assert self._dataset is not None
            batches = _batches_of(self._dataset, columns, expression)
        for batch in batches:
            self.index_rows += batch.num_rows
            yield batch

    def distinct(self, columns: Sequence[str], expression: Any = None) -> list[tuple[Any, ...]]:
        """The distinct values of ``columns`` (python values), in order of first appearance, of the rows ``expression``
        keeps. Reads those columns only."""
        if not columns:
            return _table_scan.distinct_keys(self._index_batches(self.names[:1], expression), ())
        return _table_scan.distinct_keys(self._index_batches(columns, expression), columns)

    def runs(self, columns: Sequence[str], expression: Any = None) -> list[tuple[tuple[Any, ...], int]] | None:
        """The fields of the rows ``expression`` keeps as ``(key, rows)`` in order, if the rows of every field are
        contiguous, else None. Reads the ``columns`` only."""
        runs: list[list[Any]] = []
        finished: set[tuple[Any, ...]] = set()
        for batch in self._index_batches(columns or self.names[:1], expression):
            if not _table_scan.merge_runs(runs, finished, _table_scan.run_keys(batch, columns)):
                return None
        return [(key, count) for key, count in runs]

    def count_rows(self) -> int:
        """The rows of the input (for a Parquet dataset from the footers, no data page)."""
        if self._dataset is not None:
            return int(self._dataset.count_rows())
        return 0 if self._table is None else self._table.num_rows

    def batches(self, columns: Sequence[str], expression: Any = None, rows: int | None = None) -> Iterator[pa.RecordBatch]:
        """The rows of a path or dataset, in order, as batches of ``columns`` (counted in ``rows_read``)."""
        assert self._dataset is not None
        self.scans += 1
        keep = [n for n in self.schema.names if n in set(columns)]
        for batch in _batches_of(self._dataset, keep, expression, rows):
            self.rows_read += batch.num_rows
            yield batch

    def stream(self, columns: Sequence[str], expression: Any = None) -> Iterator[pa.RecordBatch]:
        """The batches of a one-shot input, once, as batches of ``columns`` of the rows ``expression`` keeps; the input is
        spent afterwards (a second call raises)."""
        if self._spent or self._once is None:
            raise self._gone()
        once, self._once, self._spent = self._once, None, True
        self.scans += 1
        keep = [n for n in self.schema.names if n in set(columns)]
        return self._stream_batches(once, keep, expression)

    def _stream_batches(self, once: Any, keep: list[str], expression: Any) -> Iterator[pa.RecordBatch]:
        batches = once.to_batches() if isinstance(once, _pads.Scanner) else once
        for batch in batches:
            table = _view_to_plain(pa.Table.from_batches([batch]))
            if expression is not None:
                table = table.filter(expression)
            for part in table.select(keep).to_batches():
                self.rows_read += part.num_rows
                yield part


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


_digest = _gridmeta.digest


class _Grid:
    """The latitudes and longitudes (flat, in the row order of the fields on it) of a grid."""

    def __init__(
        self,
        lat: pa.Array,
        lon: pa.Array,
        grid_id: str,
        file_lon: pa.Array | None = None,
        info: _gridmeta.GridInfo | None = None,
        grid_shape: tuple[int, int] | None = None,
    ) -> None:
        self.lat = lat
        self.lon = lon
        #: the longitudes as the file stores them if the table has a column of them, else None (``lon`` is them)
        self.file_lon = file_lon
        self.size = len(lat)
        self.grid_id = grid_id
        inferred = _infer_axes(lat, lon)
        #: the 1-D axes of a regular grid, which locations search by index arithmetic (None: any other grid)
        self.axes: _zarr_locations.GridAxes | None = None if inferred is None else inferred[0]
        #: what the export recorded of the grid (None: nothing, e.g. a table of a database)
        self.info = info
        #: the shape ``(Nj, Ni)`` of the rows: the regular axes' if there are any (never overridden), else the shape given
        #: to the reader (``grid_shape=``), else the one the export recorded; ``(size,)`` if none fits the grid
        self.shape: tuple[int, ...] = (self.size,)
        if inferred is not None:
            self.shape = inferred[1]
        elif grid_shape is not None and grid_shape[0] * grid_shape[1] == self.size:
            self.shape = grid_shape
        elif info is not None and info.shape(self.size) is not None:
            self.shape = info.shape(self.size) or self.shape
        #: the longitudes normalised once for every field on this grid, freed with it (see `_longitudes.share`)
        self.shared_lon = _longitudes.share(lon if file_lon is None else file_lon)


class _Catalogue:
    """The grids of a normalized export, read once from ``grid/``: each grid's points in ``point`` order."""

    def __init__(self, dataset: _pads.Dataset, lat_name: str, lon_name: str, file_names: Sequence[str]) -> None:
        names = [*_GRID_KEYS, lat_name, lon_name, *file_names]
        table = _scan(dataset, names).combine_chunks()
        ids = _as_int(table.column("grid_id"))
        point = _as_int(table.column("point"))
        n = len(ids)
        if n > 1:
            before, after = slice(0, n - 1), slice(1, n)
            ordered = pc.or_(
                pc.greater(ids[after], ids[before]),
                pc.and_(pc.equal(ids[after], ids[before]), pc.equal(point[after], pc.add(point[before], 1))),
            )
            if not pc.all(ordered).as_py():
                order = pc.sort_indices(table, sort_keys=[("grid_id", "ascending"), ("point", "ascending")])
                table = table.take(order).combine_chunks()
                ids, point = _as_int(table.column("grid_id")), _as_int(table.column("point"))
        self.bounds: dict[int, tuple[int, int]] = {}
        if n:
            counts = pc.value_counts(ids).to_pylist()  # in order of first appearance: ascending, the table is sorted
            start = 0
            for entry in counts:
                self.bounds[int(entry["values"])] = (start, int(entry["counts"]))
                start += int(entry["counts"])
            firsts = pa.array([s for s, _ in self.bounds.values()], pa.int64())
            rank = pc.dictionary_encode(ids).indices.cast(pa.int64())
            if not pc.all(pc.equal(point, pc.subtract(_arange(n), firsts.take(rank)))).as_py():
                raise ValueError("the grid table of the normalized export is incomplete: its points are not 0 .. n-1")
        self.lat = _as_float(table.column(lat_name))
        self.lon = _as_float(table.column(lon_name))
        file_name = next((c for c in file_names if c in table.column_names), None)
        self.file_lon = None if file_name is None else _as_float(table.column(file_name))

    def grid(
        self, grid_id: int, info: _gridmeta.GridInfo | None = None, grid_shape: tuple[int, int] | None = None
    ) -> _Grid:
        start, count = self.bounds[grid_id]
        file_lon = None if self.file_lon is None else self.file_lon.slice(start, count)
        return _Grid(self.lat.slice(start, count), self.lon.slice(start, count), str(grid_id), file_lon, info, grid_shape)


# ---------------------------------------------------------------------------------------------------------------------
# the field
# ---------------------------------------------------------------------------------------------------------------------


class _State:
    """The fields of one read of the table: all of them, or a window of a stream, or the points a result needs. A
    `TableField` holds the state it belongs to, so a field outlives the windows after it."""

    def __init__(self) -> None:
        #: per field: the (start, rows) of its rows in the columns below
        self.bounds: list[tuple[int, int]] = []
        #: per field: the value column it reads (None: the table has none)
        self.field_value: list[str | None] = []
        self.values: dict[str, pa.Array] = {}
        self.carry: dict[str, pa.Array] = {}
        self.meta: dict[str, list[Any]] = {}
        self.raw: dict[str, list[Any]] = {}
        self.lat: pa.Array = pa.array([], pa.float64())
        self.lon: pa.Array = pa.array([], pa.float64())
        self.file_lon: pa.Array | None = None
        self.field_grid: list[_Grid | None] = []
        #: per field: its position in the whole table (None: the position in this state), for a table without message_id
        self.numbers: list[int] | None = None
        #: per field: the grid points its rows hold, sorted (None: all the points of its grid); None if every field has
        #: all its points (a partial read of the points the locations need sets it)
        self.points: list[pa.Array | None] | None = None
        #: a window of a stream: its grids are copied, they must not keep the window's columns alive
        self.window = False


class TableField:
    """
    One field of a `TableReader`: the rows of one group of the table, the whole grid at fixed values of the identifying
    columns.

    It implements the `gribtoarrow.Field` properties as far as the table has the columns (``variable``, ``level``,
    ``level_type``, ``valid_time``, ``reference_time``, ``step``, ``start_step``, ``member``, ``grid_id``); the others
    are None. Creating one reads no data.
    """

    __slots__ = ("_pos", "_reader", "_state")

    def __init__(self, reader: TableReader, pos: int, state: _State | None = None) -> None:
        self._reader = reader
        self._pos = pos
        self._state = reader._state if state is None else state

    def _meta(self, role: str) -> Any:
        column = self._state.meta.get(role)
        return None if column is None else column[self._pos]

    @property
    def field_id(self) -> int:
        """The ``message_id`` of the field if the table has one, else its position (by first appearance)."""
        value = None if self._reader._variables else self._meta("message_id")  # a wide table's fields share rows
        if value is not None:
            return int(value)
        numbers = self._state.numbers
        return self._pos if numbers is None else numbers[self._pos]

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
        """The ``units`` of the mapping of a wide table (``variables=``), else None."""
        value = self._meta("units")
        return None if value is None else str(value)

    @property
    def grid_id(self) -> str:
        """An md5 of the latitude / longitude columns: fields with the same id have the same grid."""
        return self._reader._grid_of(self._pos, self._state).grid_id

    def _positions(self, indexes: pa.Array) -> pa.Array:
        """The rows of the field which hold the grid positions ``indexes``: themselves, unless the state holds only the
        points a result needs (see `TableReader._spatial_state`)."""
        points = None if self._state.points is None else self._state.points[self._pos]
        if self._state.points is None or points is None:
            return indexes
        found = pc.index_in(indexes, value_set=points)
        if found.null_count != indexes.null_count:
            raise RuntimeError("internal error: a grid point which was not read was asked for")
        return found

    def _only_points(self) -> bool:
        return self._state.points is not None and self._state.points[self._pos] is not None

    def _values(self) -> pa.Array | None:
        """The values of the field, None if the table has no value column."""
        state = self._state
        name = state.field_value[self._pos]
        if name is None:
            return None
        if self._only_points():
            raise RuntimeError("internal error: the whole grid of a field which was read for its locations only")
        start, count = state.bounds[self._pos]
        return state.values[name].slice(start, count)

    def _carried(self, indexes: pa.Array | None = None) -> pa.Table:
        """The ``keep=`` columns of the field (all its rows, or the rows at the grid positions ``indexes``)."""
        state = self._state
        start, count = state.bounds[self._pos]
        if indexes is None and self._only_points():
            raise RuntimeError("internal error: the whole grid of a field which was read for its locations only")
        columns = {}
        for name, column in state.carry.items():
            part = column.slice(start, count)
            columns[name] = part if indexes is None else part.take(self._positions(indexes))
        return pa.table(columns)

    def get_data(self, *, names: ColumnNames | None = None, longitudes: Longitudes | None = None, missing: Missing | None = None) -> pa.Table:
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
        grid = self._reader._grid_of(self._pos, self._state)
        columns = {
            colnames.GRID_LATITUDE: grid.lat,
            colnames.GRID_LONGITUDE: grid.file_lon if grid.file_lon is not None else grid.lon,
        }
        values = self._values()
        if values is not None:
            columns[colnames.GRID_VALUE] = values
        table = _located_carried(pa.table(columns), self._carried() if self._reader._keep else None)
        return colnames.apply(
            table,
            colnames.resolve(names, self._reader),
            _longitudes.resolve(longitudes, self._reader),
            self._missing_value(missing),
        )

    def _missing_value(self, missing: Missing | None) -> float | None:
        """What the missing points are replaced with (None: they stay null); a table has no marker for ``"file"``."""
        return _missing.replacement(_missing.resolve(missing, self._reader), lambda: None)

    def _gather(self, indexes: pa.Array) -> pa.Array | None:
        """The values at the grid positions ``indexes`` (int64), null where missing; None without a value column."""
        values = self._values_at()
        return None if values is None else values.take(self._positions(indexes))

    def _values_at(self) -> pa.Array | None:
        """The rows of the field (all its grid points, or those a partial read kept)."""
        state = self._state
        name = state.field_value[self._pos]
        if name is None:
            return None
        start, count = state.bounds[self._pos]
        return state.values[name].slice(start, count)

    def _carry(self) -> Any:
        """The ``carry`` function of the located results (None without ``keep=``)."""
        return self._carried if self._reader._keep else None

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        """Arrow PyCapsule protocol: the same data as `get_data` with the settings' column names and longitudes."""
        return self.get_data().__arrow_c_stream__(requested_schema)

    def _head(self) -> Head:
        valid = self.valid_time
        return (self.parameter_id, self.member, self.reference_time or valid, valid)

    def get_data_with_locations(
        self, *, names: ColumnNames | None = None, longitudes: Longitudes | None = None, missing: Missing | None = None
    ) -> pa.Table:
        """
        The values at the locations given to `TableReader.with_locations` which are inside the grid.

        The columns are those of `GribMessage.get_data_with_locations`; ``parameterId`` and ``modelNo`` are the
        table's (null without the column), ``forecast_date`` its ``forecast_date`` / ``reference_time`` column, else the
        valid time. See `ZarrField.get_data_with_locations`.
        """
        return colnames.apply(
            self._data_with_locations(),
            colnames.resolve(names, self._reader),
            _longitudes.resolve(longitudes, self._reader),
            self._missing_value(missing),
        )

    def _data_with_locations(self) -> pa.Table:
        reader = self._reader
        located = reader._located(reader._grid_of(self._pos, self._state), self._pos, self._state)
        table = data_with_locations(located, self._gather, self._head(), reader._location_options, self._carry())
        return reader._finish_located(table, self)

    def get_data_in_shapes(self, *, names: ColumnNames | None = None, longitudes: Longitudes | None = None, missing: Missing | None = None) -> pa.Table:
        """The values at the grid points inside the shapes given to `TableReader.with_shapes`; the columns of
        `GribMessage.get_data_in_shapes`."""
        return colnames.apply(
            self._data_in_shapes(),
            colnames.resolve(names, self._reader),
            _longitudes.resolve(longitudes, self._reader),
            self._missing_value(missing),
        )

    def _data_in_shapes(self) -> pa.Table:
        reader = self._reader
        if reader._shapes is None:
            raise ArrowGenericException("No shapes have been set on the reader: use with_shapes")
        return data_in_shapes(
            reader._located(reader._grid_of(self._pos, self._state), self._pos, self._state), self._gather, self._head(), self._carry()
        )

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
        ``__arrow_c_stream__`` (polars, DuckDB ...). The columns the pipeline needs are read into memory at the first
        read (a one-shot stream is read whole, once). The grid columns are ``Latitudes`` / ``Longitudes`` / ``Values``
        or ``latitude`` / ``longitude`` / ``value``; the value column is optional (without it the results have no
        ``value``). A directory with ``grid/`` and ``values/`` (``to_parquet(layout="normalized")``) is read as a
        normalized export. Not with ``values=`` / ``grid=``.
    values, grid : table-like, optional
        The two parts of a normalized export as separate sources (keyword-only; both or neither), for query results:
        ``values`` is ``values/`` (the identifying columns, ``grid_id``, ``point`` and the value), ``grid`` is ``grid/``
        (``grid_id``, ``point``, the coordinates). Each is a path, a dataset, an Arrow table or reader, or anything with
        ``__arrow_c_stream__`` (a DuckDB relation, a polars DataFrame). The rows of each may come in any order. The results
        are those of the directory form. A path or dataset is scanned for the columns needed only.
    grids : table-like, optional
        The grid table: one row per grid with ``grid_id`` (int64), ``key`` (string), ``gridType``, ``Ni``, ``Nj``,
        ``radius_km`` (any subset, but ``grid_id`` or ``key``), as ``gribtoarrow.export_grids`` returns it and
        ``to_parquet(layout="normalized")`` writes it under ``grids/``. It gives the shape and the radius of a table
        which has no footer metadata (a query result). Precedence: ``grid_shape=`` / ``radius=``, then ``grids=``,
        then the footer metadata, then the defaults. A normalized source matches a grid by ``grid_id``, a long table by
        ``key``. A bad table is a ``ValueError`` which names the column.
    field_by : sequence of str, optional
        The columns whose values identify a field. Default: every identifying column the table has (``message_id``,
        ``shortName``, ``parameterId``, ``typeOfLevel``, ``level``, ``step``, ``startStep``, ``datetime``,
        ``forecast_date``, ``modelNo`` and their aliases ``variable``, ``level_type``, ``valid_time``,
        ``reference_time``, ``member``). Fields are in order of first appearance and their rows are in grid order.
    radius : float, optional
        The earth radius (km) of the distances. Default: the radius the export recorded for the grid (``radius_km`` of
        ``gribtoarrow:grids``, the radius GRIB itself uses for that message), else 6371.229, GRIB's default. The argument
        wins over the metadata.
    grid_shape : (int, int), optional
        ``(nj, ni)``: the shape of the rows of a grid, for a table which does not record it (from a database, or an
        export from before the metadata). It applies to every grid of exactly ``nj * ni`` points which is not a regular
        lat / lon grid (those keep the axes recovered from the coordinates), and wins over the shape the export recorded.
        The points of the grid must be in row-major order, ``ni`` points to a row (GRIB's order). It makes
        ``cells="touched"`` / ``"fraction"`` work on a curvilinear grid and gives the locations the domain tolerance
        of a 2-D grid. Two positive integers, else ``ValueError``.
    longitudes : {"normalised", "file", "both"}, optional
        The longitudes of everything this reader and its fields produce, unless a call says otherwise.
    names : {"legacy", "v1"}, optional
        The column names, as ``longitudes``.
    variable_names : {"off", "eccodes", "noaa", "canonical"} or mapping, optional
        Add the ``variable`` and ``units`` columns to the tables of this reader, see `to_table`. ``units`` is read back
        from the ``units`` column of the table if it has one (an export written with this setting), else null.
    missing : {"null", "file"} or float, optional
        What a point missing under a GRIB bitmap holds in the tables of this reader (see `gribtoarrow.get_defaults`
        for the default): null or a number, as ``longitudes``. A table has no missing value marker: ``"file"`` is
        the same as ``"null"``. The nulls of the value column are what is replaced.
    keep : sequence of str, optional
        Columns of the table to carry into the results: `get_data` / `to_table` (after the value) and, with
        `with_locations` / `with_shapes`, the columns of the grid point of each row (after ``value`` and ``rank``).
        With ``neighbours`` each row carries its own point's columns; ``interpolate`` raises ``ValueError``
        (ambiguous). Unknown columns, and names which are columns of the results, raise ``ValueError``. Default: none.
    stream : bool, optional
        Whether to read the table a window of fields at a time instead of holding it: ``None`` (default) does for a Parquet
        path or dataset of 10 million rows or more (when its fields are contiguous, else it is read whole), ``True`` always
        for a path or dataset, and for a one-shot input (a record batch reader, a scanner, ``__arrow_c_stream__``) says that its
        rows are grouped by field (``ORDER BY`` the identifying columns): it is then consumed in one pass, a second pass
        raises ``RuntimeError`` and an ungrouped stream raises ``ValueError``. ``False`` reads the table whole. The results
        are the same. See "Large inputs" in the README.
    variables : mapping, optional
        For a *wide* table, one column per variable: maps each such column to the field(s) it gives, either
        ``{"t2m": "2t"}`` (column -> variable short name) or ``{"t2m": {"variable": "2t", "level": 2,
        "level_type": "heightAboveGround", "units": "K", "step": 6}}`` (any of ``variable``, ``parameter_id``,
        ``level``, ``level_type``, ``step``, ``start_step``, ``valid_time``, ``reference_time``, ``member``,
        ``units``; the variable defaults to the column's name). The mapping is explicit: nothing is guessed. The table
        is read as if it were the long table with one field per (group of rows, mapped column), the groups being formed
        by the identifying columns the table has (``step``, ``datetime`` ...), and the results are those of that long
        table; the mapping gives roles the table lacks (to `where` and ``local_time``). The mapped columns must be
        numeric and the table must have no value column. The columns not mapped are not variables (they may identify
        fields, be ``keep=`` columns, or be ignored). The data is not copied into a long table: a field is a slice of
        its column.

    Notes
    -----
    The grid of a field is its distinct (latitude, longitude) rows in order. A regular lat / lon grid (unique latitudes
    x unique longitudes, each uniform, any dimension order) is recovered and handled as the Zarr and GRIB regular
    grids are. Any other grid (curvilinear, reduced, unstructured) has no structure in a table, unless it is given one:
    by the Parquet metadata of an export (``to_parquet`` records ``Ni`` / ``Nj`` of every grid, its earth radius, and
    the ``forecast_date`` / ``modelNo`` of every message; see `table_metadata`), by a grid table (``grids=``, for a query
    result) or by ``grid_shape=``. With a shape the
    grid supports ``cells="touched"`` / ``"fraction"`` and locations use the domain tolerance of a 2-D grid, as GRIB
    and Zarr do; without one only ``cells="centre"`` and the tolerance of the unstructured Zarr grids. A table without
    metadata (an older export, a database, an in-memory ``to_table()``) behaves as before. When the table has no
    ``forecast_date`` / ``modelNo`` column they come from the metadata (by ``message_id``), else they are the valid
    time / null.

    Examples
    --------
    >>> table = GribReader("forecast.grib").to_table()  # doctest: +SKIP
    >>> reader = TableReader(table).where(variable="2t").with_locations("stations.csv", nearest="valid")  # doctest: +SKIP
    >>> result = reader.to_table()  # doctest: +SKIP
    """

    def __init__(
        self,
        source: Any = None,
        *,
        values: Any = None,
        grid: Any = None,
        grids: Any = None,
        field_by: Sequence[str] | None = None,
        radius: float | None = None,
        grid_shape: Sequence[int] | None = None,
        longitudes: Longitudes | None = None,
        names: ColumnNames | None = None,
        missing: Missing | None = None,
        keep: Sequence[str] | None = None,
        variables: Mapping[str, str | Mapping[str, Any]] | None = None,
        stream: bool | None = None,
        variable_names: VariableNames | None = None,
    ) -> None:
        self._init_state(longitudes, names, missing, variable_names)
        if stream is not None and not isinstance(stream, bool):
            raise ValueError(f"stream must be True, False or None, got {stream!r}")
        #: whether to read the table a window of fields at a time (None: for a path or dataset of many rows; a one-shot
        #: input is read whole), see the class docstring
        self._stream_mode = stream
        #: the rows of a dataset from which on a pass streams (``stream=None``), and the rows of a window
        self._stream_rows = _STREAM_ROWS
        self._window_rows = _WINDOW_ROWS
        #: the windows of fields read by streaming passes (0: every pass read the table whole)
        self.windows_read = 0
        #: private switch: push the ``where`` conditions and the points of the locations to the scan (results are the same)
        self._pushdown = True
        self._where_specs: list[tuple[str, Any]] = []
        self._spec_expressions: dict[int, Any] = {}
        self._ranks: dict[tuple[Any, ...], int] | None = None
        self._spatial_scope = False
        if radius is not None and (isinstance(radius, bool) or not isinstance(radius, (int, float)) or not radius > 0):
            raise ValueError(f"radius must be a positive number of km, got {radius!r}")
        #: the earth radius given to the reader (None: each grid's own, from the metadata of the export, else 6371.229)
        self._radius_arg = None if radius is None else float(radius)
        self.radius = _zarr_locations.DEFAULT_RADIUS_KM if radius is None else float(radius)
        self._grid_shape = _check_grid_shape(grid_shape)
        self._metadata: _gridmeta.TableMetadata | None = None
        #: the grid table given by the user (``grids=``), which wins over the metadata of the files
        self._grids_arg: _gridmeta.TableMetadata | None = None
        if grids is not None:
            self._grids_arg = _gridmeta.TableMetadata()
            self._grids_arg.add_grids(_gridmeta.parse_grid_table(_table_like(grids)))
        if isinstance(field_by, str):
            field_by = [field_by]
        if isinstance(keep, str):
            keep = [keep]
        self._lock = threading.RLock()
        self._iterator: Iterator[TableField] | None = None
        self._location_lat: pa.Array | None = None
        self._location_lon: pa.Array | None = None
        self._located_cache: dict[tuple[str, float], Located] = {}
        self.location_builds = 0

        #: a normalized export: the grid table (read once, on first use) and the values table
        self._grid_dataset: _pads.Dataset | None = None
        self._catalogue: _Catalogue | None = None
        self._normalized_columns: list[str] = []
        if values is not None or grid is not None:
            # the two parts of a normalized export as separate sources (query results)
            if source is not None:
                raise ValueError("pass either source or values= and grid=, not both")
            if values is None or grid is None:
                raise ValueError("values= and grid= go together: the two parts of a normalized export")
            self._grid_dataset = _dataset_of(grid)
            source = values
        elif source is None:
            raise TypeError("TableReader needs a source (or values= and grid=)")
        else:
            directories = _normalized_dirs(source)
            if directories is not None:
                self._grid_dataset = _open_path(directories[0])
                source = directories[1]
        if self._grid_dataset is not None and variables:
            raise ValueError(
                "variables= is for wide tables; a normalized export (grid/ and values/) is long, one value column"
            )
        self._source = _Source(source, stream)
        grid_names = [] if self._grid_dataset is None else list(self._grid_dataset.schema.names)
        if self._grid_dataset is not None:
            missing_keys = [k for k in _GRID_KEYS if k not in grid_names or k not in self._source.names]
            if missing_keys:
                raise ValueError(
                    f"not a normalized export: grid/ and values/ must both have the columns {list(_GRID_KEYS)}, "
                    f"{missing_keys} missing"
                )
            # the coordinates come from grid/; the keys which tie the two tables together are not columns of the results
            self._normalized_columns = [n for n in grid_names if role_of(n) in ("latitude", "longitude")]
        #: the columns of the table (the file longitude column, which only holds the longitudes as the file has them, apart)
        self._columns = [
            *(n for n in self._source.names if n not in _FILE_LONGITUDE and n not in self._grid_keys()),
            *(n for n in self._normalized_columns if n not in _FILE_LONGITUDE),
        ]
        self._file_names = [n for n in (*self._source.names, *grid_names) if n in _FILE_LONGITUDE]
        self._field_by_arg = None if field_by is None else list(dict.fromkeys(field_by))
        self._keep = tuple(dict.fromkeys(keep or ()))
        #: a wide table: column -> metadata of the field(s) it gives (empty: a long table)
        self._variables = _parse_variables(variables)
        #: the roles every mapped column gives, which then need no column of the table
        self._mapped_roles = frozenset(
            role for role in _MAPPABLE if self._variables and all(role in spec for spec in self._variables.values())
        )
        #: the needs of the ``where`` calls and of the terminal call being made (`to_parquet(partition_by=...)`)
        self._where_needs: list[Need] = []
        self._terminal_needs: list[Need] = []
        # what the construction arguments need, from the schema alone: one error for everything missing
        self._check(self._needs()).raise_if_missing()
        self._check_keep_names()
        self._check_variables()
        mapped = set(self._variables)
        self._by_role: dict[str, str | None] = {
            role: next((n for n in aliases if n in self._columns and n not in mapped), None)
            for role, aliases in _IDENTITY.items()
        }
        self._lat_name = self._first(ROLES["latitude"])
        self._lon_name = self._first(ROLES["longitude"])
        self._value_names: list[str] = (
            list(self._variables) if self._variables else [n for n in colnames.VALUE_COLUMNS if n in self._columns][:1]
        )
        if self._field_by_arg is not None:
            self._group = self._field_by_arg
        else:
            self._group = [n for n in dict.fromkeys(self._by_role.values()) if n is not None]
        self.field_by = tuple(self._group)
        #: the columns held in memory (None until the first read) and the ``where`` conditions the rows were read with
        self._loaded: frozenset[str] | None = None
        self._loaded_conds: frozenset[int] = frozenset()
        #: every column read from the source, by whatever scan; `columns_read` shows them
        self._columns_seen: frozenset[str] | None = None
        #: the fields in memory (every row of the pushed ``where``)
        self._state = _State()
        self._carry_types: dict[str, pa.DataType] = {
            name: self._source.schema.field(name).type for name in self._keep if name in self._source.schema.names
        }
        self._level_type_: pa.DataType = pa.int64()
        level_column = self._by_role["level"]
        if level_column is not None and pa.types.is_floating(self._source.schema.field(level_column).type):
            self._level_type_ = pa.float64()
        if any(isinstance(spec.get("level"), float) for spec in self._variables.values()):
            self._level_type_ = pa.float64()
        self._grids: dict[str, _Grid] = {}

    def _grid_keys(self) -> tuple[str, ...]:
        return () if self._grid_dataset is None else _GRID_KEYS

    def _first(self, names: Sequence[str]) -> str:
        return next(n for n in names if n in self._columns)

    # ---- the plan: what the pipeline needs from the columns ------------------------------------------------------------

    @staticmethod
    def _bind(reader_type: type, name: str, args: tuple[Any, ...], kwargs: dict[str, Any]) -> dict[str, Any]:
        """The arguments of a configuring call by name (empty if they do not fit the signature: the call itself then
        raises)."""
        try:
            bound = inspect.signature(getattr(reader_type, name)).bind(None, *args, **kwargs)
        except TypeError:
            return {}
        bound.apply_defaults()
        arguments = dict(bound.arguments)
        arguments.pop(next(iter(arguments), ""), None)  # self
        return arguments

    def _needs(self) -> list[Need]:
        """Everything the pipeline needs: the construction arguments, every recorded configuring call, the ``where``
        conditions and the terminal call being made."""
        needs = needs_for("reading", {})
        needs += needs_for("field_by", {"field_by": self._field_by_arg})
        needs += needs_for("keep", {"keep": self._keep})
        needs += needs_for("variables", {"variables": list(self._variables)})
        for name, args, kwargs in self._replay:
            if name in REQUIREMENTS:
                needs += needs_for(name, self._bind(type(self), name, args, kwargs))
        return needs + self._where_needs + self._terminal_needs

    def _find(self, need: Need) -> str | None:
        """The column of the table which satisfies ``need``, or None."""
        if need.role is not None:
            if self._variables and (need.role == "value" or need.role in self._mapped_roles):
                return "variables="
            return next((n for n in need.accepted if n in self._columns), None)
        return need.column if need.column in self._columns else None

    def _check(self, needs: Sequence[Need]) -> TableCheck:
        rows = [CheckRow(n.operation, n.role or n.column or "", n.accepted, self._find(n)) for n in needs]
        return TableCheck(rows, self._columns)

    def check(self) -> TableCheck:
        """
        What the pipeline of this reader needs from the columns of the table, and whether the table has it.

        The needs are those of what has been asked of the reader so far (``field_by``, ``keep``, `with_locations`
        and `with_shapes`, `where`, the terminal call of the last `to_parquet`), found at run time, not by reading
        your code. Only the schema of the table is looked at: no data is read. The result shows, for each
        operation, the role it needs and the column which provides it or MISSING; this method raises nothing, but the
        first read raises one ``ValueError`` listing everything that is missing.

        Returns
        -------
        TableCheck
            ``ok``, ``missing``, ``rows`` and ``columns``.
        """
        return self._check(self._needs())

    def _check_call(self, name: str, args: tuple[Any, ...], kwargs: dict[str, Any]) -> None:
        if name not in REQUIREMENTS:
            return
        arguments = self._bind(type(self), name, args, kwargs)
        check = self._check([*self._needs(), *needs_for(name, arguments)])
        check.raise_if_missing()
        if name == "with_locations" and self._keep and arguments.get("interpolate") is not None:
            raise ValueError(
                f"keep= can not be used with interpolate={arguments['interpolate']!r}: a row is the weighted mean of several grid points, so "
                "the carried columns would be ambiguous. Use neighbours= (each row carries its own point's columns)"
            )

    def where(self, **selection: Any) -> TableReader:
        needs = needs_for("where", {"selection": selection})
        self._check([*self._needs(), *needs]).raise_if_missing()
        super().where(**selection)
        self._where_needs += needs
        for name, wanted in selection.items():
            self._where_specs.append((name, _snapshot(wanted)))
        return self

    where.__doc__ = _BaseReader.where.__doc__

    @contextlib.contextmanager
    def _spatial(self, enabled: bool) -> Generator[None]:
        """Inside a terminal call whose results are made of the points of the locations only, a normalized export may be
        read for those points (`_spatial_state`)."""
        before, self._spatial_scope = self._spatial_scope, enabled
        try:
            yield
        finally:
            self._spatial_scope = before

    def _points_only(self, method: Any, args: tuple[Any, ...], kwargs: dict[str, Any], parquet: bool) -> bool:
        """Whether a call of ``to_table`` / ``to_parquet`` uses only the rows at the points of the locations: it writes the
        location (or shape) results, in the long layout, with no H3 cells."""
        try:
            bound = inspect.signature(method).bind(self, *args, **kwargs)
        except TypeError:
            return False
        bound.apply_defaults()
        arguments = bound.arguments
        if arguments.get("h3_resolution") is not None or (parquet and arguments.get("layout") != "long"):
            return False
        use = arguments.get("with_locations")
        return bool(self._selects_points() if use is None else use)

    @functools.wraps(_BaseReader.to_table)
    def to_table(self, *args: Any, **kwargs: Any) -> pa.Table:
        with self._spatial(self._points_only(_BaseReader.to_table, args, kwargs, False)):
            return _BaseReader.to_table(self, *args, **kwargs)

    @functools.wraps(_BaseReader.to_parquet)
    def to_parquet(self, *args: Any, **kwargs: Any) -> Any:
        with self._spatial(self._points_only(_BaseReader.to_parquet, args, kwargs, True)):
            return _BaseReader.to_parquet(self, *args, **kwargs)

    def _plan_terminal(self, name: str, arguments: dict[str, Any]) -> None:
        self._terminal_needs = []
        needs = needs_for(name, arguments)
        if arguments.get("variable_names") and self._has_units:
            needs.append(Need(f"{name}(variable_names=...)", None, "units"))  # read back what an export wrote
        self._check([*self._needs(), *needs]).raise_if_missing()
        self._terminal_needs = needs

    @contextlib.contextmanager
    def _only_heights(self) -> Generator[None]:
        if self._source.is_once:
            raise ValueError("height=: a stream can be read only once, so the height of the model can't come from it: give model_height=")

        def forget() -> None:  # the conditions of what is in memory are positions in the list which is exchanged
            if self._loaded_conds:
                self._loaded, self._loaded_conds = None, frozenset()
            self._spec_expressions = {}

        with self._lock:
            forget()
            specs, self._where_specs = self._where_specs, [("variable", list(_height_correction.NAMES))]
        try:
            yield
        finally:
            with self._lock:
                forget()
                self._where_specs = specs

    @property
    def _has_units(self) -> bool:
        """Whether the table has a ``units`` column of strings, which is not one of its wide values."""
        if "units" not in self._source.schema.names or "units" in self._variables:
            return False
        kind = self._source.schema.field("units").type
        if pa.types.is_dictionary(kind):
            kind = kind.value_type
        return pa.types.is_string(kind) or pa.types.is_large_string(kind) or pa.types.is_string_view(kind)

    def _units_of(self, field: Any) -> str | None:
        units = super()._units_of(field)
        if units is None and isinstance(field, TableField) and self._has_units:
            column = field._state.raw.get("units")
            units = None if column is None else column[field._pos]
        return units

    def _parameter_of(self, field: TableField) -> tuple[int | None, _variables.Parameter | None, str]:
        """By the ``parameterId`` column, else (a Zarr export has none) by the ERA5 or cfgrib name."""
        param_id = field.parameter_id or None
        parameter = _variables.find(param_id) if param_id else _variables.from_zarr_name(field.variable)
        return param_id, parameter, field.variable + (f" (paramId {param_id})" if param_id else "")

    def _check_variables(self) -> None:
        """A mapped column must be numeric, and a table has either a value column or a mapping, not both."""
        if not self._variables:
            return
        for name in self._variables:
            kind = self._source.schema.field(name).type
            if not (pa.types.is_integer(kind) or pa.types.is_floating(kind) or pa.types.is_decimal(kind)):
                raise ValueError(f"variables= maps the column {name!r}, which is not numeric (it is {kind})")
        value = next((n for n in colnames.VALUE_COLUMNS if n in self._columns and n not in self._variables), None)
        if value is not None:
            raise ValueError(
                f"variables= is ambiguous: the table has a value column {value!r} as well as the columns to map "
                f"{list(self._variables)}. A table is either long (one value column) or wide (variables=): drop "
                "the one you do not mean"
            )

    def _check_keep_names(self) -> None:
        reserved = _RESERVED
        for name in self._keep:
            if name in reserved or name in self._file_names or role_of(name) in ("latitude", "longitude", "value"):
                raise ValueError(
                    f"keep= column {name!r} is already a column of the results (a coordinate, the value or one of the "
                    "columns which identify a field): it can not be carried as well"
                )

    def _check_carried_names(self) -> None:
        """A ``keep=`` column must not have the name of a column of the locations or of the shapes."""
        if not self._keep:
            return
        if self._shapes is not None:
            names = self._shapes.passthrough.column_names + ["fraction"]
        elif self._locations is not None:
            names = self._locations.column_names
        else:
            return
        for name in self._keep:
            if name in names:
                raise ValueError(
                    f"keep= column {name!r} is also a column of the locations / shapes (which are passed through to the "
                    "results): rename one of them"
                )

    def _wanted(self, check: TableCheck) -> set[str]:
        """The columns to read: the grid, the value, what identifies the fields, ``keep=`` and what the checked
        operations found."""
        wanted = {self._lat_name, self._lon_name, *self._value_names, *self._file_names, *self._keep, *self._group}
        wanted.update(c for c in self._by_role.values() if c is not None)
        wanted.update(row.found for row in check.rows if row.found is not None)
        if self._grid_dataset is not None:
            wanted.update(_GRID_KEYS)  # the coordinates are not in the values: they come from grid/
        return wanted & set(self._source.names)

    @property
    def columns_read(self) -> list[str] | None:
        """The columns read from the source: only those the pipeline needs. None until the table was first read."""
        seen = self._columns_seen
        return None if seen is None else [n for n in self._source.names if n in seen]

    @property
    def rows_read(self) -> int:
        """The rows the data scans of the table (or of ``values/``) delivered so far, after the rows a pushed ``where`` /
        the points of the locations left out: what the reader actually pulled off the source. ``grid/`` and the first
        passes which read only the identifying columns (`index_rows`) are not counted."""
        return self._source.rows_read

    @property
    def index_rows(self) -> int:
        """The rows of the scans which read only the identifying columns (to find the fields of a stream, or the grids
        and fields a partial read needs)."""
        return self._source.index_rows

    @property
    def scans(self) -> int:
        """The scans of the table (or of ``values/``) made so far, the first passes included."""
        return self._source.scans

    # ---- where, pushed to the scan -----------------------------------------------------------------------------------

    def _filter_column(self, name: str) -> tuple[str, str | None, bool] | None:
        """The column a ``where`` key is tested on (with the property of the field it is, and whether the test is that of
        a raw key), if the rows of a field all hold one value of it: the columns the fields are grouped by. Else None: the
        condition is not pushed."""
        group = set(self._group_with_grid())
        names = set(self._source.names)

        def mapped(role: str) -> bool:
            return bool(self._variables) and any(role in spec for spec in self._variables.values())

        if name in _SELECTORS:
            if mapped(name):
                return None
            column = self._by_role.get(name)
            role: str | None = name
            raw = False
        else:
            role, raw = None, True
            columns = {c for c in self._by_role.values() if c is not None} | group
            columns |= {n.column for n in (*self._where_needs, *self._terminal_needs) if n.column is not None}
            if name in columns and name in names:
                column = name
            else:
                found = role_of(name)
                if found is None or mapped(found):
                    return None
                column = self._by_role.get(found)
        if column is None or column not in group or column not in names:
            return None
        return column, role, raw

    def _spec_expression(self, index: int) -> Any:
        """The filter expression of the ``index``-th ``where`` condition, or None (not pushed)."""
        known = self._spec_expressions
        if index not in known:
            name, wanted = self._where_specs[index]
            expression = None
            found = self._filter_column(name)
            if found is not None:
                column, role, raw = found
                try:
                    expression = _table_scan.condition(column, self._source.schema.field(column).type, role, name, wanted, raw)
                except (TypeError, ValueError, OverflowError, KeyError, pa.ArrowException):
                    expression = None  # a pushdown which can not be built is no pushdown
            known[index] = expression
        return known[index]

    def _pushed_conds(self) -> frozenset[int]:
        """The ``where`` conditions which are pushed to the scan."""
        if not self._pushdown or not self._rows_may_be_left_out():
            return frozenset()
        return frozenset(i for i in range(len(self._where_specs)) if self._spec_expression(i) is not None)

    def _expression(self, conds: frozenset[int]) -> Any:
        parts = [self._spec_expression(i) for i in sorted(conds)]
        return functools.reduce(lambda a, b: a & b, parts) if parts else None

    def _rows_may_be_left_out(self) -> bool:
        """Whether a read may leave rows of the table unread. A table whose fields are told apart by their identity alone
        (no ``message_id``, no ``field_by=``) is checked for repeated identities over all its rows (`_check_points_once`):
        that error is part of the results, so such a table is read whole."""
        return "message_id" in self._group_with_grid() or self._field_by_arg is not None or not self._group

    def _needs_numbers(self, conds: frozenset[int]) -> bool:
        """Whether the position of a field in the whole table is needed (a field without ``message_id`` is its position)
        and the pushed conditions leave some fields out."""
        return bool(conds) and (bool(self._variables) or self._by_role["message_id"] is None)

    def _group_with_grid(self) -> list[str]:
        normalized = self._grid_dataset is not None
        return [*self._group, "grid_id"] if normalized and "grid_id" not in self._group else list(self._group)

    def _global_ranks(self) -> dict[tuple[Any, ...], int]:
        """The position of every field of the whole table (by first appearance): one scan of the identifying columns."""
        if self._ranks is None:
            keys = self._source.distinct(self._group_with_grid(), None)
            self._ranks = {key: i for i, key in enumerate(keys)}
        return self._ranks

    # ---- reading --------------------------------------------------------------------------------------------------------

    def _prepare(self) -> set[str]:
        """Validates the plan against the schema, and returns the columns it needs."""
        check = self._check(self._needs())
        check.raise_if_missing()
        self._check_carried_names()
        return self._wanted(check)

    def _covers(self, wanted: set[str], conds: frozenset[int]) -> bool:
        """Whether what is in memory holds every row (of the columns) the pipeline needs: it has the columns, and it was
        read with no more conditions than the pipeline has now (a ``where`` added since only narrows)."""
        return self._loaded is not None and wanted <= self._loaded and self._loaded_conds <= conds

    def _ensure_loaded(self, full: bool = False) -> None:
        """Validates the plan against the schema, then reads the columns it needs (again if it now needs more), the rows
        which the ``where`` conditions can keep (every row with ``full``)."""
        with self._lock:
            wanted = self._prepare()
            conds = frozenset() if full else self._pushed_conds()
            if self._covers(wanted, conds):
                return
            self._load(wanted | (self._loaded or set()), conds)

    def _load(self, wanted: set[str], conds: frozenset[int]) -> None:
        table = self._source.read(sorted(wanted), self._expression(conds))
        ranks = self._global_ranks() if self._needs_numbers(conds) else None
        self._state = self._build_state(table, ranks=ranks)
        self._grids = {}
        self._loaded = frozenset(table.column_names)
        self._loaded_conds = conds
        self._columns_seen = self._loaded | (self._columns_seen or frozenset())

    def _plan_ids(self, table: pa.Table, ids: pa.Array, group: Sequence[str], keys: Sequence[tuple[Any, ...]]) -> pa.Array:
        """The index in ``keys`` of the field of every row (``ids``: the rows numbered by field in this table)."""
        n = table.num_rows
        if n == 0:
            return ids
        rows = pa.table({"id": ids, "row": _arange(n)}).group_by("id", use_threads=False).aggregate([("row", "min")])
        firsts = rows.column("row_min")
        columns = _table_scan._key_columns(table.take(firsts), group)
        index = {key: i for i, key in enumerate(keys)}
        try:
            mapping = [index[key] for key in zip(*(c.to_pylist() for c in columns))]
        except KeyError as e:
            raise ValueError(f"the source has rows of a field the first pass did not find ({e}): it changed while it was read") from None
        lookup = [0] * (int(pc.max(rows.column("id")).as_py()) + 1)
        for local, planned in zip(rows.column("id").to_pylist(), mapping):
            lookup[local] = planned
        return pa.array(lookup, pa.int64()).take(ids)

    def _build_state(
        self,
        table: pa.Table,
        *,
        keys: Sequence[tuple[Any, ...]] | None = None,
        ranks: dict[tuple[Any, ...], int] | None = None,
        points: dict[int, pa.Array | None] | None = None,
        window: bool = False,
        first: int = 0,
    ) -> _State:
        """The fields of ``table``: the rows of each, contiguous and in order of first appearance of the field. With
        ``keys`` the fields are those (in that order, one may have no row); ``ranks``: the position of every field in the
        whole table (else ``first``: the position of the first field of a window of a stream); ``points`` (normalized): the
        rows hold only these points of each grid."""
        normalized = self._grid_dataset is not None
        group = self._group_with_grid()
        state = _State()
        state.window = window
        ids = _group_ids(table, group)
        n = table.num_rows
        if keys is not None:
            ids = self._plan_ids(table, ids, group, keys)
        if n and not pc.all(pc.greater_equal(ids.slice(1), ids.slice(0, n - 1))).as_py():
            order = pc.sort_indices(ids)  # stable: the rows of a field keep their order
            table = table.take(order).combine_chunks()
            ids = ids.take(order)
        self._check_points_once(table, ids, group, normalized)
        found = pc.value_counts(ids).to_pylist() if n else []
        if keys is None:
            counts = [c["counts"] for c in sorted(found, key=lambda c: c["values"])]
        else:
            counts = [0] * len(keys)
            for entry in found:
                counts[entry["values"]] = entry["counts"]
        starts = [0] * len(counts)
        for i in range(1, len(counts)):
            starts[i] = starts[i - 1] + counts[i - 1]
        state.bounds = list(zip(starts, counts))

        if normalized:
            self._read_catalogue()
        else:
            state.lat = _as_float(table.column(self._lat_name))
            state.lon = _as_float(table.column(self._lon_name))
        state.values = {name: _as_float(table.column(name)) for name in self._value_names}
        state.field_value = [self._value_names[0] if self._value_names else None] * len(state.bounds)
        state.carry = {name: _combined(table.column(name)) for name in self._keep}
        # the longitudes as the file stores them, when the table kept them (longitudes="both"): the output of
        # longitudes="file" and of the file column of "both" (the lookups use the table's own longitude column)
        file_name = next((n for n in table.column_names if n in _FILE_LONGITUDE), None)
        state.file_lon = None if file_name is None else _as_float(table.column(file_name))
        firsts = pa.array(starts, pa.int64())
        raw_needs = [n.column for n in (*self._where_needs, *self._terminal_needs) if n.column is not None]
        for column in self._raw_columns(group, raw_needs):
            if column not in table.column_names:
                continue
            if keys is not None and column in group:
                at = group.index(column)
                state.raw[column] = [key[at] for key in keys]
                continue
            if keys is not None and 0 in counts:
                raise RuntimeError(f"internal error: a field without rows needs the column {column!r}")
            first = _plain(table.column(column)).take(firsts)
            if pa.types.is_timestamp(first.type):
                first = first.cast(pa.timestamp("us"))
            state.raw[column] = first.to_pylist()
        for role, column in self._by_role.items():
            if column is not None:
                state.meta[role] = state.raw[column]
        if ranks is not None:
            field_keys = keys if keys is not None else list(zip(*(state.raw[c] for c in group)))
            state.numbers = [ranks[tuple(key)] for key in field_keys]
        elif window:
            state.numbers = [first + i for i in range(len(counts))]
        if self._variables:
            self._unpivot(state)
        else:
            self._message_metadata(state)
        if normalized:
            if points is None:
                self._align_to_grids(state, table, ids)
            else:
                self._align_points(state, table, ids, points)
        state.field_grid = [None] * len(state.bounds)
        return state

    def _raw_columns(self, group: Sequence[str], raw_needs: Sequence[str]) -> list[str]:
        """The identifying columns whose value is kept for every field (its first row's)."""
        return list(dict.fromkeys([*[c for c in self._by_role.values() if c is not None], *group, *raw_needs]))

    def _check_points_once(self, table: pa.Table, ids: pa.Array, group: Sequence[str], normalized: bool) -> None:
        """A field holds each point of its grid at most once. Messages which repeat an identity (and, in a long table,
        the grid: its coordinates are the grid) would be merged into one field and rows lost or invented, so a table
        where that happens is an error. A table with a ``message_id`` column is never merged: it is a field's identity.
        Not checked with ``field_by=`` (the user's grouping may merge fields on purpose) or without identifying columns."""
        if table.num_rows == 0 or "message_id" in group or self._field_by_arg is not None or not self._group:
            return  # (field_by= is the user's own grouping: it may merge fields on purpose; no columns: one field)
        if normalized:
            where = [_as_int(table.column("point"))]
        else:
            where = [_plain(table.column(self._lat_name)).combine_chunks(), _plain(table.column(self._lon_name)).combine_chunks()]
        key = ids
        for part in where:
            encoded = pc.dictionary_encode(part, null_encoding="encode")
            if isinstance(encoded, pa.ChunkedArray):
                encoded = encoded.combine_chunks()
            key = pc.dictionary_encode(
                pc.add(pc.multiply(key, len(encoded.dictionary)), encoded.indices.cast(pa.int64()))
            ).indices.cast(pa.int64())
        counts = pc.value_counts(key)
        repeated = pc.greater(counts.field("counts"), 1)
        extra = pc.sum(pc.subtract(counts.field("counts"), 1)).as_py()
        if not extra:
            return
        first = pc.index(key, pc.filter(counts.field("values"), repeated)[0]).as_py()
        identity = ", ".join(f"{name}={_plain(table.column(name))[first].as_py()!r}" for name in group)
        raise ValueError(
            f"{extra} rows of the table repeat a point of their field: messages (or rows) with the same identity "
            f"({identity}) on the same grid are merged into one field, and one of the two would be lost. Keep the "
            "'message_id' column in the table (a query must select it), or pass field_by= columns which tell the "
            "messages apart."
        )

    def _message_metadata(self, state: _State) -> None:
        """The reference time and the member of the fields which the table has no column for, from the ``message_id`` of
        each field and the metadata of the export (``forecast_date`` and ``modelNo`` of its messages)."""
        missing = [role for role in ("reference_time", "member") if self._by_role[role] is None]
        ids = state.meta.get("message_id")
        if ids is None:
            return
        messages = self.table_metadata().messages
        if not messages:
            return
        found = [None if i is None else messages.get(int(i)) for i in ids]
        if "reference_time" in missing and any(m is not None and m.forecast_date is not None for m in found):
            state.meta["reference_time"] = [None if m is None else m.forecast_date for m in found]
        if "member" in missing and any(m is not None and m.model_no is not None for m in found):
            state.meta["member"] = [None if m is None else m.model_no for m in found]
        if any(m is not None and m.radius_km is not None for m in found):
            # internal, not a role: the earth radius of each field's message (see `_radius_of`)
            state.meta["_radius"] = [None if m is None else m.radius_km for m in found]

    def _read_catalogue(self) -> None:
        """The grids of a normalized export (once): ``grid/`` read for its keys and coordinates only."""
        if self._catalogue is None:
            assert self._grid_dataset is not None
            in_grid = set(self._grid_dataset.schema.names)
            self._catalogue = _Catalogue(
                self._grid_dataset, self._lat_name, self._lon_name, [n for n in self._file_names if n in in_grid]
            )

    def _align_to_grids(self, state: _State, table: pa.Table, ids: pa.Array) -> None:
        """Puts the rows of every field in the point order of its grid, one row per point of the grid: a point the
        field has no row for is a null value. The coordinates are those of ``grid/``, so no row's are needed."""
        assert self._catalogue is not None
        bounds = self._catalogue.bounds
        gids = [int(g) for g in state.raw["grid_id"]]
        unknown = sorted({g for g in gids if g not in bounds})
        if unknown:
            raise ValueError(f"values/ refers to grids which grid/ does not have: grid_id {unknown[:5]}")
        point = _as_int(table.column("point"))
        n = table.num_rows
        starts = pa.array([s for s, _ in state.bounds], pa.int64())
        sizes = [bounds[g][1] for g in gids]
        if n and not pc.all(pc.greater_equal(point, 0)).as_py():
            raise ValueError("values/ has a negative point")
        if (
            [c for _, c in state.bounds] == sizes
            and (n == 0 or pc.all(pc.equal(point, pc.subtract(_arange(n), starts.take(ids)))).as_py())
        ):
            return  # every field has all the points of its grid, in order: nothing to move
        pieces: list[pa.Array] = []
        for (start, count), size in zip(state.bounds, sizes):
            mine = point.slice(start, count)
            if count and pc.max(mine).as_py() >= size:
                raise ValueError(f"values/ has a point beyond the {size} points of its grid")
            if count == size and pc.all(pc.equal(mine, _arange(size))).as_py():
                pieces.append(pc.add(_arange(size), start))
            else:
                where = pc.index_in(_arange(size), value_set=mine)  # null: the field has no row for that point
                pieces.append(pc.add(where, start))
        taken = pa.concat_arrays(pieces) if pieces else pa.array([], pa.int64())
        state.values = {name: column.take(taken) for name, column in state.values.items()}
        state.carry = {name: column.take(taken) for name, column in state.carry.items()}
        offsets = [0]
        for size in sizes:
            offsets.append(offsets[-1] + size)
        state.bounds = [(offsets[i], size) for i, size in enumerate(sizes)]

    def _align_points(self, state: _State, table: pa.Table, ids: pa.Array, points: dict[int, pa.Array | None]) -> None:
        """`_align_to_grids` of a table which has only the points ``points`` of each grid (None: all of them): every field
        then has one row per point of its grid which was read, in point order, null where the field has no row for it."""
        assert self._catalogue is not None
        bounds = self._catalogue.bounds
        gids = [int(g) for g in state.raw["grid_id"]]
        unknown = sorted({g for g in gids if g not in bounds})
        if unknown:
            raise ValueError(f"values/ refers to grids which grid/ does not have: grid_id {unknown[:5]}")
        point = _as_int(table.column("point"))
        n = table.num_rows
        if n and not pc.all(pc.greater_equal(point, 0)).as_py():
            raise ValueError("values/ has a negative point")
        pieces: list[pa.Array] = []
        sizes: list[int] = []
        for (start, count), gid in zip(state.bounds, gids):
            size = bounds[gid][1]
            mine = point.slice(start, count)
            if count and pc.max(mine).as_py() >= size:
                raise ValueError(f"values/ has a point beyond the {size} points of its grid")
            wanted = points[gid]
            asked = _arange(size) if wanted is None else wanted
            sizes.append(len(asked))
            where = pc.index_in(asked, value_set=mine)  # null: the field has no row for that point
            pieces.append(pc.add(where, start))
        taken = pa.concat_arrays(pieces) if pieces else pa.array([], pa.int64())
        state.values = {name: column.take(taken) for name, column in state.values.items()}
        state.carry = {name: column.take(taken) for name, column in state.carry.items()}
        offsets = [0]
        for size in sizes:
            offsets.append(offsets[-1] + size)
        state.bounds = [(offsets[i], size) for i, size in enumerate(sizes)]
        state.points = [points[gid] for gid in gids]

    def _unpivot(self, state: _State) -> None:
        """The fields of a wide table: each group of rows once for every mapped column, which is that field's value
        column; the rows are not copied (a field is a slice of its column). The metadata of the mapping overrides the
        table's, per field."""
        columns = list(self._variables)
        k = len(columns)
        groups = len(state.bounds)
        state.bounds = [bound for bound in state.bounds for _ in columns]
        state.field_value = [column for _ in range(groups) for column in columns]
        state.raw = {name: [v for v in values for _ in columns] for name, values in state.raw.items()}
        state.meta = {role: [v for v in values for _ in columns] for role, values in state.meta.items()}
        if state.numbers is not None:
            state.numbers = [g * k + j for g in state.numbers for j in range(k)]
        for role in _MAPPABLE:
            if not any(role in spec for spec in self._variables.values()):
                continue
            values = state.meta.setdefault(role, [None] * (groups * k))
            for pos in range(groups * k):
                spec = self._variables[columns[pos % k]]
                if role in spec:
                    values[pos] = spec[role]

    # ---- streaming: the fields of a big table, a window at a time --------------------------------------------------------

    def _fields_of(self, state: _State) -> Iterator[TableField]:
        return (TableField(self, pos, state) for pos in range(len(state.bounds)))

    def _open_fields(self) -> Iterator[TableField]:
        """The fields of a pass: those in memory if they hold what the pipeline needs, else the points the locations need
        (inside `to_table` / `to_parquet`), else a stream of windows of fields for a big or one-shot input, else the
        whole table, read."""
        with self._lock:
            wanted = self._prepare()
            conds = self._pushed_conds()
            if self._covers(wanted, conds):
                return self._fields_of(self._state)
            if self._spatial_scope:
                partial = self._spatial_state(wanted, conds)
                if partial is not None:
                    return self._fields_of(partial)
            streamed = self._stream(wanted, conds)
            if streamed is not None:
                return streamed
            self._ensure_loaded()
            return self._fields_of(self._state)

    def _stream(self, wanted: set[str], conds: frozenset[int]) -> Iterator[TableField] | None:
        """The windows of fields of a pass which does not hold the table, or None: the table is read whole (an input in
        memory; a dataset below ``stream_rows`` rows; rows which are not contiguous by field)."""
        mode = self._stream_mode
        source = self._source
        if mode is False or self._derived is not None:
            return None
        group = self._group_with_grid()
        columns = sorted(wanted)
        if source.is_once:
            if mode is not True:
                return None
            if self._needs_numbers(conds):
                conds = frozenset()  # (the position of a field in the whole stream is not known without a second pass)
            return self._stream_once(columns, group, conds)
        if source.dataset is None:
            return None
        if mode is None and source.count_rows() < self._stream_rows:
            return None
        expression = self._expression(conds)
        runs = source.runs(group, expression)
        if runs is None:
            return None
        ranks = self._global_ranks() if self._needs_numbers(conds) else None
        self._columns_seen = frozenset(columns) | (self._columns_seen or frozenset())
        return self._stream_dataset(runs, columns, expression, ranks)

    def _stream_dataset(
        self,
        runs: list[tuple[tuple[Any, ...], int]],
        columns: list[str],
        expression: Any,
        ranks: dict[tuple[Any, ...], int] | None,
    ) -> Iterator[TableField]:
        rows = _table_scan.Rows(self._source.batches(columns, expression, self._window_rows))
        keys = [key for key, _ in runs]
        i = 0
        while i < len(runs):
            j, total = i, 0
            while j < len(runs) and (j == i or total + runs[j][1] <= self._window_rows):
                total += runs[j][1]
                j += 1
            state = self._build_state(rows.take(total), keys=keys[i:j], ranks=ranks, window=True, first=i)
            self.windows_read += 1
            yield from self._fields_of(state)
            del state
            i = j

    def _stream_once(self, columns: list[str], group: list[str], conds: frozenset[int]) -> Iterator[TableField]:
        batches = self._source.stream(columns, self._expression(conds))
        self._columns_seen = frozenset(columns) | (self._columns_seen or frozenset())
        return self._windows_of_stream(batches, group)

    def _windows_of_stream(self, batches: Iterator[pa.RecordBatch], group: list[str]) -> Iterator[TableField]:
        runs: list[list[Any]] = []
        finished: set[tuple[Any, ...]] = set()
        rows = _table_scan.Rows()

        emitted = 0

        def windows(table: pa.Table, done: list[list[Any]]) -> Iterator[TableField]:
            nonlocal emitted
            state = self._build_state(table, keys=[key for key, _ in done], window=True, first=emitted)
            emitted += len(done)
            yield from self._fields_of(state)

        for batch in batches:
            if not _table_scan.merge_runs(runs, finished, _table_scan.run_keys(batch, group)):
                raise ValueError(
                    "stream=True needs the rows of every field to be contiguous (a query with ORDER BY the identifying "
                    "columns, such as message_id), but a field came back after another one. Sort the rows, or leave "
                    "stream=False: the stream is then read whole"
                )
            rows.push(batch)
            complete = rows.rows - runs[-1][1]
            if complete >= self._window_rows:
                done, runs = runs[:-1], runs[-1:]
                yield from windows(rows.take(complete), done)
        if runs:
            yield from windows(rows.take(rows.rows), runs)

    # ---- the points the locations need -------------------------------------------------------------------------------------

    def _spatial_state(self, wanted: set[str], conds: frozenset[int]) -> _State | None:
        """The fields of a normalized export with only the rows the locations (or shapes) need, for `to_table` and
        `to_parquet`: the grids are known from ``grid/``, so the points each field's results are made of are known before
        ``values/`` is read, and only those are. Every field is there, as with the whole table (a field with none of the
        points has null values). None where that does not hold exactly: the whole table is then read."""
        if (
            self._grid_dataset is None
            or not self._pushdown
            or self._derived is not None
            or not self._selects_points()
            or self._source.is_once
            or not self._rows_may_be_left_out()
        ):
            return None
        group = self._group_with_grid()
        raw_needs = [n.column for n in (*self._where_needs, *self._terminal_needs) if n.column is not None]
        if any(c not in group for c in self._raw_columns(group, raw_needs) if c in self._source.names):
            return None  # a column which is not constant over a field: its first row is read
        expression = self._expression(conds)
        keys = self._source.distinct(group, expression)
        self._read_catalogue()
        assert self._catalogue is not None
        at = group.index("grid_id")
        gids = list(dict.fromkeys(int(key[at]) for key in keys))
        unknown = sorted(g for g in gids if g not in self._catalogue.bounds)
        if unknown:
            raise ValueError(f"values/ refers to grids which grid/ does not have: grid_id {unknown[:5]}")
        radii: dict[int, set[float]] = {g: set() for g in gids}
        messages = self.table_metadata().messages if "message_id" in group else {}
        for key in keys:
            gid = int(key[at])
            message = messages.get(int(key[group.index("message_id")])) if messages and key[group.index("message_id")] is not None else None
            radii[gid].add(self._radius_with(self._normalized_grid(gid), None if message is None else message.radius_km))
        points: dict[int, pa.Array | None] = {}
        clauses: list[tuple[int, pa.Array | None]] = []
        for gid in gids:
            grid = self._normalized_grid(gid)
            needed = [pc.drop_null(self._locate(grid, radius).fetch_index) for radius in sorted(radii[gid])]
            found = pc.unique(pa.concat_arrays([a.cast(pa.int64()) for a in needed])) if needed else pa.array([], pa.int64())
            found = found.take(pc.array_sort_indices(found))
            if len(found) * 2 < grid.size:
                points[gid] = found
                if len(found):
                    clauses.append((gid, found))
            else:
                points[gid] = None
                clauses.append((gid, None))
        if all(p is None for p in points.values()):
            return None  # nothing to leave out
        scan = _table_scan.point_filter(clauses)
        table = self._source.read(sorted(wanted), scan if expression is None else expression & scan)
        self._columns_seen = frozenset(table.column_names) | (self._columns_seen or frozenset())
        ranks = self._global_ranks() if self._needs_numbers(conds) else None
        return self._build_state(table, keys=keys, ranks=ranks, points=points)

    # ---- structure -------------------------------------------------------------------------------------------------

    def __len__(self) -> int:
        """The number of fields of the table (reads the table the first time; with ``where`` conditions pushed to the
        scan, counts the fields of the whole table from their identifying columns). A stream read with ``stream=True``
        and already consumed has no length: TypeError, which ``list(reader)`` (it asks the length after starting the
        pass) takes as "unknown"."""
        try:
            return self._len()
        except RuntimeError as e:
            if self._source._spent:
                raise TypeError(str(e)) from None
            raise

    def _len(self) -> int:
        with self._lock:
            wanted = self._prepare()
            conds = self._pushed_conds()
            if not conds or (self._loaded is not None and not self._loaded_conds and wanted <= self._loaded):
                self._ensure_loaded(full=bool(conds))
                return len(self._state.bounds)
            self._columns_seen = frozenset(self._wanted(self._check(self._needs()))) | (self._columns_seen or frozenset())
            return len(self._global_ranks()) * (len(self._variables) or 1)

    def _normalized_grid(self, gid: int) -> _Grid:
        """The grid ``gid`` of ``grid/``."""
        assert self._catalogue is not None
        with self._lock:
            grid = self._grids.get(str(gid))
            if grid is None:
                grid = self._grids[str(gid)] = self._catalogue.grid(gid, self.table_metadata().by_id.get(gid), self._grid_shape)
            return grid

    def _grid_of(self, pos: int, state: _State | None = None) -> _Grid:
        """The grid of field ``pos`` (of ``state``, the table's by default), one `_Grid` for all the fields with the same
        coordinates."""
        state = self._state if state is None else state
        grid = state.field_grid[pos]
        if grid is not None:
            return grid
        if self._grid_dataset is not None:
            grid = self._normalized_grid(int(state.raw["grid_id"][pos]))
            state.field_grid[pos] = grid
            return grid
        start, count = state.bounds[pos]
        lat, lon = state.lat.slice(start, count), state.lon.slice(start, count)
        file_lon = None if state.file_lon is None else state.file_lon.slice(start, count)
        grid_id = _gridmeta.table_key(lat, lon, file_lon)
        with self._lock:
            grid = self._grids.get(grid_id)
            if grid is None:
                info = self.table_metadata().grids.get(grid_id)
                if state.window:  # a copy: the grid is kept, the window's columns must not be
                    lat, lon = pa.concat_arrays([lat]), pa.concat_arrays([lon])
                    file_lon = None if file_lon is None else pa.concat_arrays([file_lon])
                grid = self._grids[grid_id] = _Grid(lat, lon, grid_id, file_lon, info, self._grid_shape)
            state.field_grid[pos] = grid
            return grid

    def table_metadata(self) -> _gridmeta.TableMetadata:
        """What the export of the table recorded of its grids and messages (`gribtoarrow.to_parquet` writes it in the
        key-value metadata of every file): read once, from the footers of the files (no data page) or the schema of the
        table. Empty for a table which has none (an older export, a database, a table made by other means)."""
        with self._lock:
            if self._metadata is None:
                parts = self._source.metadata_parts()
                if self._grid_dataset is not None:
                    parts += _footers(self._grid_dataset) if isinstance(self._grid_dataset, _pads.FileSystemDataset) else []
                metadata = _gridmeta.TableMetadata(parts)
                self._metadata = metadata if self._grids_arg is None else metadata.overlay(self._grids_arg)
            return self._metadata

    def _given_grid(self, grid: _Grid) -> _gridmeta.GridInfo | None:
        """The entry of ``grid`` in the grid table given as ``grids=`` (None: no such table or no such grid)."""
        if self._grids_arg is None:
            return None
        if self._catalogue is not None:
            return self._grids_arg.by_id.get(int(grid.grid_id))
        return self._grids_arg.grids.get(grid.grid_id)

    def _radius_of(self, grid: _Grid, pos: int | None = None, state: _State | None = None) -> float:
        """The earth radius (km) of the distances on ``grid``: ``radius=`` if given, else the one the export recorded for
        the message of the field at ``pos``, else the one it recorded for the grid, else 6371.229."""
        radii = (self._state if state is None else state).meta.get("_radius")
        message = None if pos is None or radii is None else radii[pos]
        return self._radius_with(grid, message)

    def _radius_with(self, grid: _Grid, message_radius: float | None) -> float:
        if self._radius_arg is not None:
            return self._radius_arg
        given = self._given_grid(grid)
        if given is not None and given.radius_km is not None:
            return given.radius_km  # the grid table is the user's: it wins over what the files say of a message
        if message_radius is not None:
            return message_radius
        if grid.info is not None and grid.info.radius_km is not None:
            return grid.info.radius_km
        return _zarr_locations.DEFAULT_RADIUS_KM

    def _all_grids(self) -> list[_Grid]:
        """The grids of every field of the table (whatever ``where`` keeps). A normalized export gives them from ``grid/``
        and one column of ``values/``, not its rows."""
        if self._grid_dataset is not None:
            with self._lock:
                self._prepare()
                self._read_catalogue()
                assert self._catalogue is not None
                gids = [int(key[0]) for key in self._source.distinct(["grid_id"], None)]
                unknown = sorted(g for g in gids if g not in self._catalogue.bounds)
                if unknown:
                    raise ValueError(f"values/ refers to grids which grid/ does not have: grid_id {unknown[:5]}")
                for gid in gids:
                    self._normalized_grid(gid)
                return list(self._grids.values())
        self._ensure_loaded(full=True)
        for pos in range(len(self._state.bounds)):
            self._grid_of(pos)
        return list(self._grids.values())

    # ---- hooks of _BaseReader --------------------------------------------------------------------------------------

    def _start_iteration(self) -> None:
        self._iterator = iter(self._open_fields())

    def _next_field(self) -> TableField:
        if self._iterator is None:
            self._start_iteration()
        assert self._iterator is not None
        return next(self._iterator)

    def _field_id(self, field: TableField) -> int:
        return field.field_id

    def _export_grid(self, field: TableField) -> dict[str, Any] | None:
        grid = self._grid_of(field._pos, field._state)
        known = grid.info
        nj, ni = grid.shape if len(grid.shape) == 2 else (None, None)
        return {
            "gridType": None if known is None else known.grid_type,
            "Ni": ni,
            "Nj": nj,
            "radius_km": self._radius_arg or (None if known is None else known.radius_km),
        }

    def _export_message(self, field: TableField) -> dict[str, Any]:
        return {"forecast_date": field.reference_time, "modelNo": field.member}

    def _level_type(self) -> pa.DataType:
        return self._level_type_

    def _identity_types(self) -> dict[str, pa.DataType]:
        schema = dict(_ID_FIELDS)
        schema["level"] = self._level_type()
        return schema

    def _format_field_table(self, field: TableField, with_locations: bool, missing: Missing = "null") -> pa.Table:
        if not with_locations:
            data = field.get_data(names="legacy", longitudes="file", missing=missing)
        elif self._shapes is not None:
            data = field.get_data_in_shapes(names="legacy", longitudes="file", missing=missing)
        else:
            data = field.get_data_with_locations(names="legacy", longitudes="file", missing=missing)
        n = data.num_rows
        for name in self._keep:
            if name in _ID_FIELDS:
                raise ValueError(f"keep= column {name!r} is already a column of the result: rename it in the source table")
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
            if name != colnames.GRID_VALUE or self._value_names:
                columns[name] = pa.array([], pa.float64())
        for name, kind in self._carry_types.items():
            columns[name] = pa.array([], kind)
        return pa.table(columns)

    def _empty_selection(self) -> pa.Table:
        table = super()._empty_selection()
        if not self._value_names:
            table = table.remove_column(table.column_names.index("value"))
        if self._carry_types:
            # after the value (and the rank), before the columns of height and local_time
            names = table.column_names
            at = next((names.index(n) for n in ("uncorrected_value", "timezone") if n in names), len(names))
            for name, kind in self._carry_types.items():
                table = table.add_column(at, name, pa.array([], kind))
                at += 1
        return table

    def _raw_key(self, field: TableField, name: str) -> Any:
        """The value of an identifying column (by its name in the table) of the field."""
        column = field._state.raw.get(name)
        if column is None:
            role = role_of(name)  # shortName, variable ... of a table which has the other naming, or a mapping
            return None if role is None else field._meta(role)
        return column[field._pos]

    def _apply_locations(self, lat: pa.Array, lon: pa.Array, options: LocationOptions) -> None:
        with self._lock:
            self._location_lat, self._location_lon = lat, lon
            self._located_cache.clear()

    def _apply_shapes(self, shape_set: Any, if_empty: str, cells: str) -> None:
        if cells != "centre":
            unstructured = [g for g in self._all_grids() if g.axes is None and len(g.shape) != 2]
            if unstructured:
                self._shapes = None
                mismatched = [
                    f"an entry gives Ni x Nj = {g.info.ni} x {g.info.nj} for a grid of {g.size} points"
                    for g in unstructured
                    if g.info is not None and g.info.ni is not None and g.info.nj is not None and g.info.shape(g.size) is None
                ]
                hint = f" ({'; '.join(dict.fromkeys(mismatched))}: an entry which does not match the points is ignored)" if mismatched else ""
                raise ValueError(
                    f"cells={cells!r} needs a regular lat / lon grid or the (nj, ni) shape of the grid, but the table "
                    f"has no grid structure for {len(unstructured)} of its {len(self._grids)} grids{hint} (not a complete, "
                    "uniform lat x lon grid in row order: curvilinear, reduced, cropped or unordered, and no shape "
                    "recorded for it). Pass grid_shape=(nj, ni) if the rows of the grid are in that order (an export "
                    "made by this version of gribtoarrow records the shape of its grids in its Parquet metadata, "
                    "except for grids without one, such as reduced ones), or use cells='centre'."
                )
        with self._lock:
            self._located_cache.clear()

    def _located(self, grid: _Grid, pos: int | None = None, state: _State | None = None) -> Located:
        """The locations (or shapes) inside ``grid`` with their nearest grid points, computed once per grid (and earth
        radius) and shared by every field on it; ``pos`` is the field's (of ``state``), whose message may record its own
        radius."""
        return self._locate(grid, self._radius_of(grid, pos, state))

    def _locate(self, grid: _Grid, radius: float) -> Located:
        selection = self._shapes
        if selection is None and (self._location_lat is None or self._locations is None):
            raise ArrowGenericException("No locations have been set on the reader")
        with self._lock:
            found = self._located_cache.get((grid.grid_id, radius))
            if found is not None:
                return found
            if selection is not None:
                hits, fraction = _zarr_locations.find_in_shapes(
                    grid.lat,
                    grid.lon,
                    grid.shape,
                    grid.axes,
                    radius,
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
                    grid.lat, grid.lon, grid.shape, grid.axes, radius, self._location_lat, self._location_lon
                )
                # the grid point as the table holds it (a regular axis may be unwrapped across the +-180 seam)
                lon = grid.lon if grid.file_lon is None else grid.file_lon
                hits = hits._replace(nearest_latitude=grid.lat.take(hits.index), nearest_longitude=lon.take(hits.index))
                options = self._location_options
                candidates = None
                if options.bilinear:
                    candidates = _zarr_locations.find_bilinear(
                        grid.lat, grid.lon, grid.axes, radius, hits, self._location_lat, self._location_lon
                    )
                elif not options.is_default:
                    depth = max(options.neighbours, _zarr_locations.VALID_CANDIDATE_DEPTH) if options.valid else options.neighbours
                    candidates = _zarr_locations.find_candidates(
                        grid.lat,
                        grid.lon,
                        radius,
                        hits,
                        self._location_lat,
                        self._location_lon,
                        depth,
                        options.max_distance,
                    )
                self.location_builds += 1
                found = Located(hits, self._locations.take(hits.rows), candidates)
            self._located_cache[(grid.grid_id, radius)] = found
            return found

    def location_cache_info(self) -> dict[str, int]:
        """The lookups of `with_locations` and `with_shapes`: ``grids`` held and ``builds`` done (one per grid)."""
        return {"grids": len(self._located_cache), "builds": self.location_builds}

    def __repr__(self) -> str:
        if self._loaded is None:
            return f"<TableReader {len(self._columns)} columns, not read yet>"
        bounds = self._state.bounds
        return f"<TableReader {len(bounds)} fields, {sum(c for _, c in bounds)} rows>"


def open_table(source: Any = None, **kwargs: Any) -> TableReader:
    """
    Open extracted data (Parquet, Arrow, a stream) as a `TableReader`.

    The source is anything `TableReader` accepts. A directory with ``grid/`` and ``values/`` subdirectories, as
    ``to_parquet(layout="normalized")`` writes, is read with the normalized fast path: the grids come from ``grid/``
    (read once, with only their keys and coordinates), and only the value, identity and ``grid_id`` / ``point``
    columns of ``values/`` are scanned, so no coordinate is read, joined or hashed per field. Any other source is read
    as a long table.

    Parameters
    ----------
    source : str, os.PathLike, pyarrow.dataset.Dataset, pyarrow.Table, pyarrow.RecordBatchReader or Arrow-like
        A normalized export directory, a Parquet file or directory, a dataset, a table, a record batch reader or
        anything with ``__arrow_c_stream__``. Not given with ``values=`` and ``grid=``.
    **kwargs
        Passed to `TableReader` (``values`` and ``grid``: the two parts of a normalized export from two queries;
        ``grids``: the grid table; ``field_by``, ``radius``, ``grid_shape``, ``longitudes``, ``names``, ``keep``,
        ``variables``; ``variables`` is not allowed for a normalized export).

    Returns
    -------
    TableReader

    Examples
    --------
    >>> reader = gribtoarrow.open_table("export/")  # doctest: +SKIP
    >>> reader.where(variable="2t").with_locations("stations.csv").to_table()  # doctest: +SKIP
    """
    return TableReader(source, **kwargs)
