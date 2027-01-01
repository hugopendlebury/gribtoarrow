"""`scan_grib` (a polars ``LazyFrame``) and `grib_dataset` (a ``pyarrow.dataset.Dataset``, for DuckDB): GRIB files as
lazy tables, whose filters and column choices decide which messages are decoded.

The first query walks the headers of the file once (`_Index`: the identifying columns of `to_table`, the byte offset and
the number of points of every message). Each query is then answered in three steps:

1. **Prune.** The filter is evaluated on the identifying columns only, one row per message. A message is dropped when
   its rows can not match whatever its values are; conditions on values or coordinates never drop one.
2. **Decode** the messages left, in threads, each read at its byte offset (``messageAt``, which does not disturb an
   iteration of the reader). A query which needs the identifying columns only decodes nothing: the number of rows of
   a message is in its header.
3. **Filter** the rows exactly. The engines trust a source to apply what they push down and do not check again, so the
   pruning is only ever an optimisation.

``shortName`` and ``typeOfLevel`` are plain strings here, not dictionaries as in `to_table`: DuckDB does not push a
filter on a dictionary column down.
"""

from __future__ import annotations

import contextvars
import os
import threading
from collections import deque
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, NoReturn, TypeVar

import pyarrow as pa
import pyarrow.compute as _pc
import pyarrow.dataset as pads
import pyarrow.fs as pafs

from . import _longitudes, _missing, _names, _settings, _variables
from ._longitudes import Longitudes
from ._missing import Missing
from ._names import ColumnNames
from ._reader import (
    _ID_FIELDS,
    IDENTITY_COLUMNS,
    GribMessage,
    GribReader,
    _default_workers,
    _message_identity,
)
from ._variables import VariableNames

if TYPE_CHECKING:
    import polars as pl

pc: Any = _pc  # the functions of pyarrow.compute are generated at import time, invisible to type checkers

_T = TypeVar("_T")

__all__ = ["GribDataset", "grib_dataset", "scan_grib"]


def _plain(type_: pa.DataType) -> pa.DataType:
    return type_.value_type if pa.types.is_dictionary(type_) else type_


class _Index:
    """The headers of the messages of a scan: one row each, in file order."""

    def __init__(self, table: pa.Table, offsets: list[int], ids: list[int], points: list[int | None]) -> None:
        #: the identifying columns, as the scan names and types them
        self.table = table
        self.offsets = offsets
        self.ids = ids
        #: the number of grid points of each message (None: unknown)
        self.points = points
        self._fragments: pads.FileSystemDataset | None = None
        self._lock = threading.Lock()

    def __len__(self) -> int:
        return len(self.ids)

    def prune(self, expression: _pc.Expression, prunable: Sequence[str], schema: pa.Schema) -> list[int]:
        """The rows of the messages that may hold rows matching ``expression``.

        Arrow does the reasoning: each message is a fragment of a dataset (never opened) with what is known of its rows
        as partition expression, and ``get_fragments`` leaves out those which contradict the filter."""
        with self._lock:
            if self._fragments is None:
                self._fragments = self._as_fragments(prunable, schema)
            fragments = self._fragments
        try:
            return sorted(int(f.path) for f in fragments.get_fragments(filter=expression))
        except (pa.ArrowException, TypeError, ValueError):
            # not a filter Arrow can bind to the schema: decoding everything gives its result, or its error
            return list(range(len(self)))

    def _as_fragments(self, prunable: Sequence[str], schema: pa.Schema) -> pads.FileSystemDataset:
        file_format, filesystem = pads.IpcFileFormat(), pafs.LocalFileSystem()
        columns = [(name, self.table.column(name).combine_chunks()) for name in prunable]
        fragments = []
        for row in range(len(self)):
            known: Any = pc.scalar(True)
            for name, column in columns:
                value, field = column[row], pc.field(name)
                known = known & (field == value if value.is_valid else field.is_null())
            fragments.append(file_format.make_fragment(str(row), filesystem, partition_expression=known))
        return pads.FileSystemDataset(fragments, schema, file_format, filesystem)


class _Scan:
    """What `scan_grib` and `grib_dataset` share: the schema, the index and the decoding."""

    def __init__(
        self,
        source: str | os.PathLike[str] | bytes | bytearray | memoryview | GribReader,
        *,
        identity_columns: bool,
        max_workers: int | None,
        longitudes: Longitudes | None,
        names: ColumnNames | None,
        missing: Missing | None,
        variable_names: VariableNames | None,
    ) -> None:
        reader = _reader_of(source)
        if max_workers is not None and max_workers < 1:
            raise ValueError("max_workers must be at least 1")
        self.reader = reader
        self.identity_columns = identity_columns
        self.names = _names.resolve(names, reader)
        self.longitudes = _longitudes.resolve(longitudes, reader)
        self.missing = _missing.resolve(missing, reader)
        self.namer = _variables.resolve(variable_names, reader)
        self.workers: int = _settings.resolve("max_workers", max_workers, reader) or _default_workers()
        self.window: int = _settings.resolve("prefetch", None, reader) or 2 * self.workers
        self.points = reader._selects_points()
        self._predicates = list(reader._predicates)

        empty = reader._empty_table(self.points)
        if identity_columns:
            empty = reader._with_identity_columns(empty)
        if self.namer is not None:
            empty = _variables.add_columns(empty, "", "")
        empty = _names.apply(empty, self.names, self.longitudes)
        self.schema = pa.schema([pa.field(f.name, _plain(f.type), metadata=f.metadata) for f in empty.schema])
        #: the columns known from the header of a message. A pass through column of the locations or shapes may have
        #: the name of one: its values are the user's, not the message's
        own = reader._shapes.passthrough if reader._shapes is not None else reader._locations
        taken = set() if own is None else set(own.column_names)
        known = (*_ID_FIELDS, *IDENTITY_COLUMNS, *(() if self.namer is None else _variables.COLUMNS))
        self.identity = [n for n in known if n in self.schema.names and n not in taken]

        self._index: _Index | None = None
        self._index_lock = threading.Lock()
        self._path = reader._file_path()
        self._stamp = self._file_stamp()

    def _file_stamp(self) -> tuple[int, int] | None:
        if self._path is None:
            return None
        try:
            stat = os.stat(self._path)
        except OSError:
            return None  # deleted since: the open file is still readable
        return stat.st_mtime_ns, stat.st_size

    def index(self) -> _Index:
        stamp = self._file_stamp()
        if stamp is not None and stamp != self._stamp:
            raise RuntimeError(f"{self._path!r} was changed after the scan of it was made: make a new one")
        with self._index_lock:
            if self._index is None:
                self._index = self._read_index()
            return self._index

    def _read_index(self) -> _Index:
        reader = self.reader
        columns: dict[str, list[Any]] = {name: [] for name in self.identity}
        offsets: list[int] = []
        ids: list[int] = []
        points: list[int | None] = []
        position, message_id = 0, 0
        while (core := reader._core.messageAt(position, message_id)) is not None:
            message = GribMessage(core, reader)
            offset, length = message.try_get_key("offset"), message.try_get_key("totalLength")
            start = int(offset) if isinstance(offset, (int, float)) else position
            position = start + (int(length) if isinstance(length, (int, float)) and length > 0 else 1)
            message_id += 1
            if not all(predicate(message) for predicate in self._predicates):
                continue
            known = {**_message_identity(message), **reader._export_message(message)}
            if self.namer is not None:
                named = reader._named(message, self.points, self.namer)
                known.update(zip(_variables.COLUMNS, named, strict=True))
            for name, values in columns.items():
                values.append(known[name])
            offsets.append(start)
            ids.append(message_id - 1)
            count = message.try_get_key("numberOfDataPoints")
            points.append(count if isinstance(count, int) and count >= 0 else None)
        if self.namer is not None:
            self.namer.warn()
        table = pa.table(
            {n: pa.array(v, self.schema.field(n).type) for n, v in columns.items()},
            schema=pa.schema([self.schema.field(n) for n in columns]),
        )
        return _Index(table, offsets, ids, points)

    def _header_table(self, index: _Index, row: int, columns: Sequence[str]) -> pa.Table | None:
        """``columns`` of a message without decoding it; None if its values, or its number of rows, are needed."""
        count = index.points[row]
        if self.points or count is None or not columns or not set(columns) <= set(self.identity):
            return None
        arrays = [pa.repeat(index.table.column(name)[row], count) for name in columns]
        return pa.table(arrays, schema=pa.schema([self.schema.field(name) for name in columns]))

    def read(self, index: _Index, row: int, columns: Sequence[str]) -> pa.Table:
        """``columns`` of the rows of a message, with the types of the schema."""
        table = self._header_table(index, row, columns)
        if table is not None:
            return table
        return self._decode(index, row).select(list(columns)).cast(
            pa.schema([self.schema.field(name) for name in columns])
        )

    def _decode(self, index: _Index, row: int) -> pa.Table:
        core = self.reader._core.messageAt(index.offsets[row], index.ids[row])
        if core is None:
            raise RuntimeError(f"message {index.ids[row]} of {self._path or 'the data'} is no longer there")
        message = GribMessage(core, self.reader)
        table = self.reader._field_table(
            message, self.points, self.missing, identity_columns=self.identity_columns, namer=self.namer
        )
        return _names.apply(table, self.names, self.longitudes)

    def run(self, rows: Sequence[int], task: Callable[[int], _T]) -> Iterator[_T]:
        """``task(row)`` for every row, in order, in threads. The number of messages in flight starts at one and doubles
        up to the prefetch window, so a query which stops early (``LIMIT``) does not decode a window full for nothing."""
        if not rows:
            return
        if len(rows) == 1 or self.workers == 1:
            yield from map(task, rows)
            return
        executor = ThreadPoolExecutor(max_workers=self.workers, thread_name_prefix="gribtoarrow-scan")
        pending: deque[Future[_T]] = deque()
        todo = iter(rows)
        ahead = 1
        try:
            while True:
                while len(pending) < ahead and (row := next(todo, None)) is not None:
                    pending.append(executor.submit(contextvars.copy_context().run, task, row))
                if not pending:
                    return
                yield pending.popleft().result()
                ahead = min(2 * ahead, self.window)
        finally:
            for future in pending:
                future.cancel()
            executor.shutdown(wait=True, cancel_futures=True)


def _reader_of(source: Any) -> GribReader:
    if isinstance(source, GribReader):
        if source._derived is not None:
            raise ValueError(
                "a reader with with_derived() can not be scanned lazily: use its to_table() or to_parquet()"
            )
        return source
    if isinstance(source, (bytes, bytearray, memoryview)):
        return GribReader.from_bytes(source)
    if not isinstance(source, (str, os.PathLike)):
        raise TypeError(f"expected a GRIB file, GRIB bytes or a GribReader, not {type(source).__name__}")
    location = os.fspath(source)
    if "://" in location:
        raise ValueError(
            "a URL can not be scanned directly: choose its messages with GribReader.from_url(url, where=...) and "
            "pass that reader"
        )
    return GribReader(location)


# ---------------------------------------------------------------------------------------------------------------------
# polars
# ---------------------------------------------------------------------------------------------------------------------


def _may_match(expression: pl.Expr, identity: pl.DataFrame) -> pl.Series | None:
    """For each message, whether its rows may match ``expression``; None if all may.

    The ands and ors at the top of the filter are taken apart. A part which reads identifying columns only is evaluated
    on them; a part which reads anything else may always match. (Nulls are as good as false: below ands and ors only,
    both drop the row.)"""
    import polars as pl

    parts = expression.meta.pop()
    if len(parts) == 2:
        first, second = parts
        for together, unknown in ((lambda a, b: a & b, False), (lambda a, b: a | b, True)):
            if not (together(first, second).meta.eq(expression) or together(second, first).meta.eq(expression)):
                continue
            one, other = _may_match(first, identity), _may_match(second, identity)
            if one is None or other is None:
                return None if unknown else (other if one is None else one)
            return together(one, other)
    if not set(expression.meta.root_names()) <= set(identity.columns):
        return None
    try:
        matches = identity.with_columns(expression.alias("")).get_column("")
    except pl.exceptions.PolarsError:
        return None  # decoding gives the error, if it is one
    return matches.fill_null(False) if matches.dtype == pl.Boolean else None


def scan_grib(
    source: str | os.PathLike[str] | bytes | bytearray | memoryview | GribReader,
    *,
    identity_columns: bool = False,
    max_workers: int | None = None,
    longitudes: Longitudes | None = None,
    names: ColumnNames | None = None,
    missing: Missing | None = None,
    variable_names: VariableNames | None = None,
) -> pl.LazyFrame:
    """
    Scans GRIB data lazily into a polars ``LazyFrame``: a filter on the message columns decides which messages are
    decoded.

    Parameters
    ----------
    source : str, os.PathLike, bytes-like or GribReader
        A GRIB file, GRIB messages in memory, or a reader, whose ``where``, ``with_locations``, ``with_shapes``,
        ``with_h3`` and ``with_conversions`` apply. Configure the reader first, and not after. For a URL pass
        ``GribReader.from_url(url, where=...)``. A reader with ``with_derived`` is not supported.
    identity_columns : bool, default False
        Add the ``forecast_date`` and ``modelNo`` (ensemble member) columns, see `GribReader.to_table`.
    max_workers : int, optional
        Number of decoding threads, see `GribReader.map`.
    longitudes, names, missing, variable_names : optional
        As for `GribReader.to_table`. The warning of ``variable_names`` about variables without a name comes with the
        first query, for all the messages.

    Returns
    -------
    polars.LazyFrame
        The columns and rows of `GribReader.to_table`, in file order, with strings in place of dictionaries.

    Raises
    ------
    ImportError
        If polars, or a version with ``polars.io.plugins``, is not installed.

    Notes
    -----
    Conditions on ``message_id``, ``shortName``, ``parameterId``, ``step``, ``startStep``, ``level``, ``typeOfLevel``,
    ``datetime``, ``forecast_date``, ``modelNo``, ``variable`` and ``units`` skip whole messages, also next to (``&``)
    conditions on values or coordinates. Those are applied to the decoded rows. A query of these columns only decodes
    nothing.

    The headers are read once, by the first query. The file must not change while the frame is in use (RuntimeError).

    Examples
    --------
    >>> import polars as pl  # doctest: +SKIP
    >>> frame = gribtoarrow.scan_grib("forecast.grib2")  # doctest: +SKIP
    >>> frame.filter(pl.col("shortName") == "2t", pl.col("step") <= 24).collect()  # doctest: +SKIP
    """
    try:
        import polars as pl
        from polars.io.plugins import register_io_source
    except ImportError as error:
        raise ImportError(
            "scan_grib needs a recent polars (pip install -U polars); grib_dataset needs only pyarrow"
        ) from error

    scan = _Scan(
        source,
        identity_columns=identity_columns,
        max_workers=max_workers,
        longitudes=longitudes,
        names=names,
        missing=missing,
        variable_names=variable_names,
    )

    def frame(table: pa.Table) -> pl.DataFrame:
        result = pl.from_arrow(table)
        assert isinstance(result, pl.DataFrame)
        return result

    schema = frame(scan.schema.empty_table()).schema

    def rows(
        with_columns: list[str] | None, predicate: pl.Expr | None, n_rows: int | None, batch_size: int | None
    ) -> Iterator[pl.DataFrame]:
        wanted = list(schema) if with_columns is None else list(with_columns)
        needed = wanted
        index = scan.index()
        kept = list(range(len(index)))
        if predicate is not None:
            needed = list(dict.fromkeys([*wanted, *predicate.meta.root_names()]))
            matches = _may_match(predicate, frame(index.table))
            if matches is not None:
                kept = [row for row, match in enumerate(matches.to_list()) if match]

        def task(row: int) -> pl.DataFrame:
            result = frame(scan.read(index, row, needed))
            if predicate is not None:
                result = result.filter(predicate)
            return result.select(wanted)

        for result in scan.run(kept, task):
            if n_rows is not None:
                result = result.head(n_rows)
                n_rows -= result.height
            yield result
            if n_rows == 0:
                return

    return register_io_source(rows, schema=schema)


# ---------------------------------------------------------------------------------------------------------------------
# pyarrow dataset (DuckDB)
# ---------------------------------------------------------------------------------------------------------------------


class GribDataset(pads.Dataset):
    """A ``pyarrow.dataset.Dataset`` over GRIB messages, made by `grib_dataset`.

    DuckDB, and others which read pyarrow datasets, call `scanner` with the columns and the filter of the query. There
    is no Arrow C++ dataset behind it (pyarrow's constructor is not called, as in Lance's ``LanceDataset``), so
    everything which would use one is replaced here or raises ``NotImplementedError``.
    """

    def __init__(self, scan: _Scan) -> None:  # deliberately without super().__init__()
        self._scan = scan

    @property
    def schema(self) -> pa.Schema:
        return self._scan.schema

    def __repr__(self) -> str:
        return f"<GribDataset of {self._scan.reader._source_name()}>\n{self.schema}"

    def scanner(
        self,
        columns: list[str] | dict[str, _pc.Expression] | None = None,
        filter: _pc.Expression | None = None,  # noqa: A002 - pyarrow's name
        batch_size: int | None = None,
        **kwargs: Any,
    ) -> pads.Scanner:
        """A scanner of ``columns`` (all by default) of the rows matching ``filter``: the headers of the messages are
        checked first and only those which may match are decoded. Other options of pyarrow's scanners are ignored."""
        scan = self._scan
        every = list(scan.schema.names)
        # an empty selection still has a number of rows, and expressions may read any column: pyarrow projects those
        simple = isinstance(columns, (list, tuple)) and len(columns) > 0
        wanted = list(columns) if simple and columns is not None else ([every[0]] if columns == [] else every)
        unknown = [name for name in wanted if name not in every]
        if unknown:
            raise KeyError(f"no column {unknown[0]!r}; the columns are {every}")
        # pyarrow does not tell which columns an expression reads: take those named in its text, which can only be too
        # many (or, for a name it would print differently, too few: then `filtered` reads all)
        text = "" if filter is None else str(filter)
        needed = list(dict.fromkeys([*wanted, *(name for name in every if name in text)]))

        def filtered(index: _Index, row: int) -> pa.Table:
            table = scan.read(index, row, needed)
            if filter is None:
                return table.select(wanted)
            try:
                return _filter(table, wanted, filter)
            except pa.ArrowInvalid:
                if len(needed) == len(every):
                    raise
                return _filter(scan.read(index, row, every), wanted, filter)

        def batches() -> Iterator[pa.RecordBatch]:
            index = scan.index()
            if filter is None:
                kept = list(range(len(index)))
            else:
                kept = index.prune(filter, scan.identity, scan.schema)
            for table in scan.run(kept, lambda row: filtered(index, row)):
                yield from table.to_batches(max_chunksize=batch_size)

        schema = pa.schema([scan.schema.field(name) for name in wanted])
        options: dict[str, Any] = {} if simple or columns is None else {"columns": columns}
        return pads.Scanner.from_batches(batches(), schema=schema, **options)

    def to_table(self, **kwargs: Any) -> pa.Table:
        return self.scanner(**kwargs).to_table()

    def to_batches(self, **kwargs: Any) -> Iterator[pa.RecordBatch]:
        return self.scanner(**kwargs).to_batches()

    def head(self, num_rows: int, **kwargs: Any) -> pa.Table:
        return self.scanner(**kwargs).head(num_rows)

    def take(self, indices: Any, **kwargs: Any) -> pa.Table:
        return self.to_table(**kwargs).take(indices)

    def count_rows(self, filter: _pc.Expression | None = None, **kwargs: Any) -> int:  # noqa: A002
        return sum(b.num_rows for b in self.scanner(columns=[], filter=filter, **kwargs).to_batches())

    def __reduce__(self) -> NoReturn:
        raise TypeError("a GribDataset can not be pickled: make one in each process")

    def _unsupported(self, *args: Any, **kwargs: Any) -> NoReturn:
        raise NotImplementedError("not available on a GribDataset: use scanner(), to_table() or a query engine")

    filter = replace_schema = get_fragments = join = join_asof = sort_by = _unsupported
    partition_expression = property(_unsupported)


def _filter(table: pa.Table, columns: list[str], expression: _pc.Expression) -> pa.Table:
    # one thread: this already runs in the threads of the scan
    return pads.dataset(table).scanner(columns=columns, filter=expression, use_threads=False).to_table()


def grib_dataset(
    source: str | os.PathLike[str] | bytes | bytearray | memoryview | GribReader,
    *,
    identity_columns: bool = False,
    max_workers: int | None = None,
    longitudes: Longitudes | None = None,
    names: ColumnNames | None = None,
    missing: Missing | None = None,
    variable_names: VariableNames | None = None,
) -> GribDataset:
    """
    GRIB data as a ``pyarrow.dataset.Dataset``, to query with SQL in DuckDB: a ``WHERE`` on the message columns decides
    which messages are decoded.

    The parameters and columns are those of `scan_grib`, which is the same for polars.

    Notes
    -----
    DuckDB pushes down comparisons, ``IN`` and ``IS NULL`` on single columns, joined by ``AND``. What it keeps to
    itself (``LIKE``, functions of a column, most ``OR`` between columns) is still right, but decodes every message.

    Examples
    --------
    >>> forecast = gribtoarrow.grib_dataset("forecast.grib2")  # doctest: +SKIP
    >>> duckdb.sql("select avg(Values) from forecast where shortName = '2t' and step = 6")  # doctest: +SKIP
    """
    return GribDataset(
        _Scan(
            source,
            identity_columns=identity_columns,
            max_workers=max_workers,
            longitudes=longitudes,
            names=names,
            missing=missing,
            variable_names=variable_names,
        )
    )
