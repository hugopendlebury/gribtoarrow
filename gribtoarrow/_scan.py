"""`scan_grib` (a polars ``LazyFrame``) and `grib_dataset` (a ``pyarrow.dataset.Dataset``, for DuckDB): GRIB files as
lazy tables, whose filters and column choices decide which messages are decoded.

The first query walks the headers of each file once (`_Index`: the identifying columns of `to_table`, the byte offset and
the number of points of every message). Each query is then answered in three steps, file after file:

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

import contextlib
import contextvars
import glob
import os
import threading
from collections import OrderedDict, deque
from collections.abc import Callable, Generator, Iterable, Iterator, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, NoReturn, TypeAlias, TypeVar

import pyarrow as pa
import pyarrow.compute as _pc
import pyarrow.dataset as pads
import pyarrow.fs as pafs

from . import _longitudes, _missing, _names, _settings, _variables
from ._headers import depends_on_data, fetch_headers, message_length, without_data
from ._longitudes import Longitudes
from ._missing import Missing
from ._names import ColumnNames
from ._reader import (
    _ID_FIELDS,
    IDENTITY_COLUMNS,
    GribMessage,
    GribReader,
    _default_workers,
    _find_index,
    _message_identity,
)
from ._remote import RangeClient, RangeRequestError
from ._stores import _anonymous_https_url
from ._variables import VariableNames

if TYPE_CHECKING:
    import polars as pl

pc: Any = _pc  # the functions of pyarrow.compute are generated at import time, invisible to type checkers

_S = TypeVar("_S")
_T = TypeVar("_T")

#: One source of a scan: a file, a glob pattern, GRIB messages in memory or a reader
Source: TypeAlias = "str | os.PathLike[str] | bytes | bytearray | memoryview | GribReader"
#: Configures the reader of the files of a scan
Configure: TypeAlias = Callable[[GribReader], GribReader]

__all__ = ["GribDataset", "grib_dataset", "scan_grib"]


def _plain(type_: pa.DataType) -> pa.DataType:
    return type_.value_type if pa.types.is_dictionary(type_) else type_


class _Index:
    """The headers of the messages of one file of a scan: one row each, in file order."""

    def __init__(
        self, table: pa.Table, offsets: list[int], ids: list[int], points: list[int | None], file: _File
    ) -> None:
        #: the identifying columns, as the scan names and types them
        self.table = table
        self.offsets = offsets
        self.ids = ids
        #: the number of grid points of each message (None: unknown)
        self.points = points
        self.file = file
        self._fragments: pads.FileSystemDataset | None = None
        self._lock = threading.Lock()

    def __len__(self) -> int:
        return len(self.ids)

    def prune(self, expression: _pc.Expression, prunable: Sequence[str], schema: pa.Schema) -> list[int]:
        """The rows of the messages that may hold rows matching ``expression``."""
        with self._lock:
            if self._fragments is None:
                self._fragments = _as_fragments(self.table, len(self), prunable, schema)
            fragments = self._fragments
        return _prune(fragments, expression, len(self))


def _as_fragments(
    table: pa.Table, count: int, prunable: Sequence[str], schema: pa.Schema
) -> pads.FileSystemDataset:
    """A dataset with a fragment (never opened) for each of the ``count`` rows of ``table``, a message or a file, with what
    is known of it as partition expression."""
    file_format, filesystem = pads.IpcFileFormat(), pafs.LocalFileSystem()
    columns = [(name, table.column(name).combine_chunks()) for name in prunable]
    fragments = []
    for row in range(count):
        known: Any = pc.scalar(True)
        for name, column in columns:
            value, field = column[row], pc.field(name)
            known = known & (field == value if value.is_valid else field.is_null())
        fragments.append(file_format.make_fragment(str(row), filesystem, partition_expression=known))
    return pads.FileSystemDataset(fragments, schema, file_format, filesystem)


def _prune(fragments: pads.FileSystemDataset, expression: _pc.Expression, count: int) -> list[int]:
    """The rows `_as_fragments` was given that do not contradict the filter. Arrow does the reasoning."""
    try:
        return sorted(int(f.path) for f in fragments.get_fragments(filter=expression))
    except (pa.ArrowException, TypeError, ValueError):
        # not a filter Arrow can bind to the schema: decoding everything gives its result, or its error
        return list(range(count))


class _File:
    """One source of a scan: a file, opened when it is needed, or a reader the caller made, which stays open."""

    def __init__(self, path: str | None, reader: GribReader | None = None) -> None:
        #: the path as it was given (None: in memory)
        self.path = path
        self.reader = reader
        self.index: _Index | None = None
        self.lock = threading.Lock()  # held while the headers are read
        self._stamp = self._read_stamp()

    def _read_stamp(self) -> tuple[int, int] | None:
        if self.path is None:
            return None
        try:
            stat = os.stat(self.path)
        except OSError:
            return None  # deleted since: a file which is open is still readable
        return stat.st_mtime_ns, stat.st_size

    def check(self) -> None:
        stamp = self._read_stamp()
        if stamp is not None and stamp != self._stamp:
            raise self.changed()

    def changed(self) -> RuntimeError:
        return RuntimeError(f"{self.path!r} was changed after the scan of it was made: make a new one")


class _RemoteFile(_File):
    """A URL: its messages are fetched one by one, those a query needs, after the headers of all."""

    def __init__(self, url: str) -> None:
        super().__init__(url)
        #: where it is read from: public buckets over HTTPS
        self.location = _anonymous_https_url(url)
        #: by offset: the header of every message, and its length if the header or the index tells
        self.headers: dict[int, tuple[bytes, int | None]] = {}

    def _read_stamp(self) -> tuple[int, int] | None:
        return None  # `_Scan._fetch` compares the header of each message it fetches


#: The requests for headers made at once. They are small, and take their time on the way.
_HEADER_REQUESTS = 32


#: The files a scan of several keeps open between messages. Those being decoded stay open whatever this is.
_MAX_OPEN = 16


class _Scan:
    """What `scan_grib` and `grib_dataset` share: the schema, the indexes and the decoding."""

    def __init__(
        self,
        source: Source | Iterable[Source],
        *,
        identity_columns: bool,
        max_workers: int | None,
        longitudes: Longitudes | None,
        names: ColumnNames | None,
        missing: Missing | None,
        variable_names: VariableNames | None,
        include_file_paths: str | None,
        configure: Configure | None,
    ) -> None:
        if max_workers is not None and max_workers < 1:
            raise ValueError("max_workers must be at least 1")
        #: the reader whose configuration the files are opened with
        self.reader, self.files = _open_sources(source, configure)
        reader = self.reader
        self.identity_columns = identity_columns
        self.names = _names.resolve(names, reader)
        self.longitudes = _longitudes.resolve(longitudes, reader)
        self.missing = _missing.resolve(missing, reader)
        self.namer = _variables.resolve(variable_names, reader)
        self.workers: int = _settings.resolve("max_workers", max_workers, reader) or _default_workers()
        self.window: int = _settings.resolve("prefetch", None, reader) or 2 * self.workers
        self.points = reader._selects_points()
        self.file_column = include_file_paths

        self.schema, self.identity = self._columns_of(reader)
        for file in self.files:
            if file.reader is None or file.reader is reader:
                continue
            if file.reader._own_settings != reader._own_settings or self._columns_of(file.reader) != (
                self.schema,
                self.identity,
            ):
                raise ValueError("the readers of one scan must have the same settings and give the same columns")
        self._opened: OrderedDict[_File, GribReader] = OrderedDict()
        self._opened_lock = threading.Lock()
        self._client = RangeClient()
        self._header_pool: ThreadPoolExecutor | None = None
        if any(isinstance(file, _RemoteFile) for file in self.files):
            for key in reader._where_names:
                if depends_on_data(key):
                    raise ValueError(f"where({key}=...) needs the data of every message, which a URL is not read for")

    def _columns_of(self, reader: GribReader) -> tuple[pa.Schema, list[str]]:
        """The schema of the scan of ``reader``, and which of the columns are known from the header of a message."""
        empty = reader._empty_table(reader._selects_points())
        if self.identity_columns:
            empty = reader._with_identity_columns(empty)
        if self.namer is not None:
            empty = _variables.add_columns(empty, "", "")
        empty = _names.apply(empty, self.names, self.longitudes)
        fields = [pa.field(f.name, _plain(f.type), metadata=f.metadata) for f in empty.schema]
        # A pass through column of the locations or shapes may have the name of a message column: its values are the
        # user's, not the message's
        own = reader._shapes.passthrough if reader._shapes is not None else reader._locations
        taken = set() if own is None else set(own.column_names)
        known = (*_ID_FIELDS, *IDENTITY_COLUMNS, *(() if self.namer is None else _variables.COLUMNS))
        identity = [n for n in known if n in empty.column_names and n not in taken]
        if self.file_column is not None:
            if self.file_column in empty.column_names:
                raise ValueError(f"include_file_paths={self.file_column!r}: there is already a column of that name")
            fields.append(pa.field(self.file_column, pa.string()))
            identity.append(self.file_column)
        return pa.schema(fields), identity

    def name(self) -> str:
        if len(self.files) == 1:
            file = self.files[0]
            return repr(file.path) if isinstance(file, _RemoteFile) else self.reader._source_name()
        return f"{len(self.files)} files"

    def _reader(self, file: _File) -> GribReader:
        """The reader of ``file``. The files used last stay open; one dropped here is closed once the messages being
        decoded are done with it."""
        if file.reader is not None:
            return file.reader
        assert file.path is not None
        with self._opened_lock:
            reader = self._opened.pop(file, None)
            if reader is None:
                reader = self.reader._open_like(file.path)
                file.check()  # it may have been replaced while it was closed
            self._opened[file] = reader
            while len(self._opened) > _MAX_OPEN:
                self._opened.popitem(last=False)
            return reader

    def index(self, file: _File) -> _Index:
        file.check()
        with file.lock:
            if file.index is None:
                file.index = self._read_index(file)
            return file.index

    def paths(self) -> pa.Table | None:
        """One row per file, with the column of `include_file_paths`: a filter on it leaves out files unread."""
        if self.file_column is None:
            return None
        return pa.table({self.file_column: pa.array([file.path for file in self.files], pa.string())})

    def select(
        self,
        files: Sequence[_File],
        rows_of: Callable[[_Index], Sequence[int]],
        task: Callable[[_Index, int], _T],
    ) -> Iterator[_T]:
        """``task`` for the messages ``rows_of`` chooses from each file, in order. The headers of the files are read in
        threads, and only a few files ahead of the decoding, so a query which stops early leaves the rest unread."""

        def todo() -> Iterator[tuple[_Index, int]]:
            ready = all(file.index is not None for file in files)
            indexes = (self.index(file) for file in files) if ready else self.run(files, self.index)
            with contextlib.closing(indexes):
                for index in indexes:
                    if self.namer is not None:
                        self.namer.warn()
                    for row in rows_of(index):
                        yield index, row

        try:
            yield from self.run(todo(), lambda chosen: task(*chosen))
        finally:
            self._client.close()

    def _headers(self, file: _File) -> Iterator[tuple[int, GribMessage]]:
        """Every message of ``file`` and its offset, to read its keys."""
        if isinstance(file, _RemoteFile):
            yield from self._remote_headers(file)
            return
        reader = self._reader(file)
        position, message_id = 0, 0
        while (core := reader._core.messageAt(position, message_id)) is not None:
            message = GribMessage(core, reader)
            offset, length = message.try_get_key("offset"), message.try_get_key("totalLength")
            start = int(offset) if isinstance(offset, (int, float)) else position
            position = start + (int(length) if isinstance(length, (int, float)) and length > 0 else 1)
            message_id += 1
            yield start, message

    def _remote_headers(self, file: _RemoteFile) -> Iterator[tuple[int, GribMessage]]:
        index = _find_index(file.location, self._client.timeout)
        lengths: dict[int, int | None] = {}  # the fields of a message with several have its offset, or none, in common
        for offset, length in zip(index.column("offset").to_pylist(), index.column("length").to_pylist(), strict=True):
            lengths[offset] = length
        spans = sorted(lengths.items())
        with self._opened_lock:
            if self._header_pool is None:
                self._header_pool = ThreadPoolExecutor(_HEADER_REQUESTS, thread_name_prefix="gribtoarrow-headers")
            pool = self._header_pool
        headers = fetch_headers(
            lambda offset, length: self._client.get(file.location, offset, length, exact=False),
            spans,
            lambda task, items: list(pool.map(task, items)),
            str(file.path),
        )
        file.headers = {
            offset: (header, message_length(header) or length)
            for (offset, length), header in zip(spans, headers, strict=True)
        }
        messages = [without_data(header) for header in headers]
        reader = self.reader._open_like(b"".join(messages))
        position = 0
        for message_id, ((offset, _), data) in enumerate(zip(spans, messages, strict=True)):
            core = reader._core.messageAt(position, message_id)
            if core is None:
                raise RangeRequestError(f"{file.path}: the header of the message at offset {offset} can not be read")
            yield offset, GribMessage(core, reader)
            position += len(data)

    def _fetch(self, file: _RemoteFile, offset: int) -> GribReader:
        """A reader of the message at ``offset``."""
        header, length = file.headers[offset]
        data = self._client.get(file.location, offset, length)
        if not data.startswith(header):
            raise file.changed()
        return self.reader._open_like(data)

    def _read_index(self, file: _File) -> _Index:
        columns: dict[str, list[Any]] = {name: [] for name in self.identity}
        offsets: list[int] = []
        ids: list[int] = []
        points: list[int | None] = []
        for start, message in self._headers(file):
            reader = message._reader
            if not all(predicate(message) for predicate in reader._predicates):
                continue
            known = {**_message_identity(message), **reader._export_message(message)}
            if self.namer is not None:
                named = reader._named(message, self.points, self.namer)
                known.update(zip(_variables.COLUMNS, named, strict=True))
            if self.file_column is not None:
                known[self.file_column] = file.path
            for name, values in columns.items():
                values.append(known[name])
            offsets.append(start)
            ids.append(message.get_grib_message_id())
            count = message.try_get_key("numberOfDataPoints")
            points.append(count if isinstance(count, int) and count >= 0 else None)
        table = pa.table(
            {n: pa.array(v, self.schema.field(n).type) for n, v in columns.items()},
            schema=pa.schema([self.schema.field(n) for n in columns]),
        )
        return _Index(table, offsets, ids, points, file)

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
        offset = index.offsets[row]
        if isinstance(index.file, _RemoteFile):
            reader = self._fetch(index.file, offset)
            core = reader._core.messageAt(0, index.ids[row])
        else:
            reader = self._reader(index.file)
            core = reader._core.messageAt(offset, index.ids[row])
        if core is None:
            raise RuntimeError(f"message {index.ids[row]} of {index.file.path or 'the data'} is no longer there")
        message = GribMessage(core, reader)
        table = reader._field_table(
            message, self.points, self.missing, identity_columns=self.identity_columns, namer=self.namer
        )
        table = _names.apply(table, self.names, self.longitudes)
        if self.file_column is not None:
            path = pa.repeat(pa.scalar(index.file.path, pa.string()), table.num_rows)
            table = table.append_column(self.file_column, path)
        return table

    def run(self, items: Iterable[_S], task: Callable[[_S], _T]) -> Generator[_T]:
        """``task(item)`` for every item, in order, in threads. The first is done alone and the number in flight then
        doubles up to the prefetch window, so a query which stops early (``LIMIT``) does not decode a window full for
        nothing."""
        todo = iter(items)
        try:
            yield from self._run(todo, task)
        finally:
            if isinstance(todo, Generator):
                todo.close()

    def _run(self, todo: Iterator[_S], task: Callable[[_S], _T]) -> Iterator[_T]:
        if self.workers == 1:
            yield from map(task, todo)
            return
        for item in todo:
            yield task(item)
            break
        executor = ThreadPoolExecutor(max_workers=self.workers, thread_name_prefix="gribtoarrow-scan")
        pending: deque[Future[_T]] = deque()
        ahead, more = 2, True
        try:
            while True:
                while more and len(pending) < ahead:
                    for item in todo:
                        pending.append(executor.submit(contextvars.copy_context().run, task, item))
                        break
                    else:
                        more = False
                if not pending:
                    return
                yield pending.popleft().result()
                ahead = min(2 * ahead, self.window)
        finally:
            for future in pending:
                future.cancel()
            executor.shutdown(wait=True, cancel_futures=True)


def _open_sources(source: Any, configure: Configure | None) -> tuple[GribReader, list[_File]]:
    """The reader with the configuration of the scan, and the files."""
    single = isinstance(source, (GribReader, str, bytes, bytearray, memoryview, os.PathLike))
    if single:
        items = _expand(source)
        single = items == [source]
    elif isinstance(source, Iterable):
        items = [item for given in source for item in _expand(given)]
        if not items:
            raise ValueError("no files to scan")
    else:
        raise TypeError(f"expected GRIB files, GRIB bytes or a GribReader, not {type(source).__name__}")
    if configure is not None and any(isinstance(item, GribReader) for item in items):
        raise ValueError("configure= is for files: configure a GribReader before passing it")

    items = [_RemoteFile(item) if _is_url(item) else item for item in items]
    # a URL is opened message by message: the reader with its configuration is over no data, and never read
    template = GribReader.from_bytes(b"GRIB") if isinstance(items[0], _RemoteFile) else _reader_of(items[0])
    if configure is not None:
        template = configure(template)
        if not isinstance(template, GribReader):
            raise TypeError(f"configure must return the reader, not {type(template).__name__}")
        _reader_of(template)  # not with_derived
    if single and not isinstance(items[0], _RemoteFile):
        return template, [_File(template._file_path(), template)]
    files: list[_File] = []
    for number, item in enumerate(items):
        if isinstance(item, _RemoteFile):
            files.append(item)
        elif isinstance(item, GribReader):
            reader = _reader_of(item)
            files.append(_File(reader._file_path(), reader))
        elif isinstance(item, (bytes, bytearray, memoryview)):
            files.append(_File(None, template if number == 0 else template._open_like(item)))
        else:
            path = _path_of(item)
            if not os.path.exists(path):
                GribReader(path)  # raises NoSuchGribFileException
            files.append(_File(path))
    return template, files


def _is_url(source: Any) -> bool:
    if not isinstance(source, str) or "://" not in source or source.startswith("file://"):
        return False
    if "*" in source:
        raise ValueError(f"{source!r}: a pattern is for local files, pass a list of URLs")
    return True


def _expand(source: Any) -> list[Any]:
    """The files of a pattern, sorted; anything else as it is. A file whose name looks like a pattern is that file."""
    if not isinstance(source, (str, os.PathLike)):
        return [source]
    pattern = os.fspath(source)
    if not isinstance(pattern, str) or "://" in pattern or not glob.has_magic(pattern) or os.path.exists(pattern):
        return [source]
    # the index files next to GRIB files (wgrib2, ECMWF, cfgrib) also match "gfs.t00z.pgrb2.0p25.f*"
    found = [p for p in glob.glob(pattern, recursive=True) if os.path.isfile(p) and not p.endswith((".idx", ".index"))]
    if not found:
        raise FileNotFoundError(f"no files match {pattern!r}")
    return sorted(found)


def _path_of(source: Any) -> str:
    if not isinstance(source, (str, os.PathLike)):
        raise TypeError(f"expected a GRIB file, GRIB bytes or a GribReader, not {type(source).__name__}")
    location = os.fspath(source)
    if "://" in location:
        raise ValueError(
            f"{location!r}: pass a path for a local file, and a URL as a string"
        )
    return location


def _reader_of(source: Any) -> GribReader:
    if isinstance(source, GribReader):
        if source._derived is not None:
            raise ValueError(
                "a reader with with_derived() can not be scanned lazily: use its to_table() or to_parquet()"
            )
        return source
    if isinstance(source, (bytes, bytearray, memoryview)):
        return GribReader.from_bytes(source)
    return GribReader(_path_of(source))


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
    source: Source | Iterable[Source],
    *,
    identity_columns: bool = False,
    max_workers: int | None = None,
    longitudes: Longitudes | None = None,
    names: ColumnNames | None = None,
    missing: Missing | None = None,
    variable_names: VariableNames | None = None,
    include_file_paths: str | None = None,
    configure: Configure | None = None,
) -> pl.LazyFrame:
    """
    Scans GRIB data lazily into a polars ``LazyFrame``: a filter on the message columns decides which messages are
    decoded.

    Parameters
    ----------
    source : str, os.PathLike, bytes-like or GribReader, or several of them
        A GRIB file, GRIB messages in memory, or a reader, whose ``where``, ``with_locations``, ``with_shapes``,
        ``with_h3`` and ``with_conversions`` apply. Configure the reader first, and not after. A reader with
        ``with_derived`` is not supported.

        A URL (``https://``, ``s3://`` and ``gs://`` for public buckets, or one fsspec knows) needs an index file next to
        the GRIB file, ``.idx`` or ``.index``. The first query fetches the header of every message, some hundred bytes each,
        and every query the messages it needs, again each time: keep the result. To choose the messages by the index
        instead, or for a private bucket, pass a ``GribReader.from_url(url, where=...)``.

        For several files pass a list, or a pattern such as ``"gfs.t00z.pgrb2.0p25.f*"`` (``**`` matches directories).
        The files of a pattern are read in the order of their names, without ``.idx`` and ``.index`` files.
    identity_columns : bool, default False
        Add the ``forecast_date`` and ``modelNo`` (ensemble member) columns, see `GribReader.to_table`.
    max_workers : int, optional
        Number of decoding threads, see `GribReader.map`.
    longitudes, names, missing, variable_names : optional
        As for `GribReader.to_table`. The warning of ``variable_names`` about variables without a name comes with the
        first query, for all the messages.
    include_file_paths : str, optional
        Add a last column of this name with the path of the file of each row, as it was given or found (null for
        GRIB in memory). A filter on it leaves out whole files, without reading their headers.
    configure : callable, optional
        Configures the reader of the files: ``configure=lambda reader: reader.with_locations(stations)``. It is called
        once, and the files share the nearest points of their grids.

    Returns
    -------
    polars.LazyFrame
        The columns and rows of `GribReader.to_table`, in file order, with strings in place of dictionaries. Several
        files follow one another, and ``message_id`` starts at 0 in each.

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

    The headers of a file are read once, by the first query that needs them. The files must not change while the frame is
    in use (RuntimeError). Files are opened when they are needed, and a scan keeps at most 16 of them open.

    Examples
    --------
    >>> import polars as pl  # doctest: +SKIP
    >>> frame = gribtoarrow.scan_grib("forecast.grib2")  # doctest: +SKIP
    >>> frame.filter(pl.col("shortName") == "2t", pl.col("step") <= 24).collect()  # doctest: +SKIP

    A forecast with a file for each step, at stations:

    >>> frame = gribtoarrow.scan_grib(  # doctest: +SKIP
    ...     "gfs.t00z.pgrb2.0p25.f*", configure=lambda reader: reader.with_locations(stations)
    ... )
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
        include_file_paths=include_file_paths,
        configure=configure,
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
        if predicate is not None:
            needed = list(dict.fromkeys([*wanted, *predicate.meta.root_names()]))

        def matching(known: pa.Table, count: int) -> Sequence[int]:
            matches = None if predicate is None else _may_match(predicate, frame(known))
            return range(count) if matches is None else [row for row, match in enumerate(matches.to_list()) if match]

        def task(index: _Index, row: int) -> pl.DataFrame:
            result = frame(scan.read(index, row, needed))
            if predicate is not None:
                result = result.filter(predicate)
            return result.select(wanted)

        files, paths = scan.files, scan.paths()
        if paths is not None:
            files = [files[row] for row in matching(paths, len(files))]
        for result in scan.select(files, lambda index: matching(index.table, len(index)), task):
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
        return f"<GribDataset of {self._scan.name()}>\n{self.schema}"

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
            def matching(index: _Index) -> Sequence[int]:
                return range(len(index)) if filter is None else index.prune(filter, scan.identity, scan.schema)

            files, paths = scan.files, scan.paths()
            if paths is not None and filter is not None:
                fragments = _as_fragments(paths, len(files), paths.column_names, scan.schema)
                files = [files[row] for row in _prune(fragments, filter, len(files))]
            for table in scan.select(files, matching, filtered):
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
    source: Source | Iterable[Source],
    *,
    identity_columns: bool = False,
    max_workers: int | None = None,
    longitudes: Longitudes | None = None,
    names: ColumnNames | None = None,
    missing: Missing | None = None,
    variable_names: VariableNames | None = None,
    include_file_paths: str | None = None,
    configure: Configure | None = None,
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
            include_file_paths=include_file_paths,
            configure=configure,
        )
    )
