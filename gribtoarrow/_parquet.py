"""Parallel Parquet export (`GribReader.to_parquet`).

Every worker thread of `GribReader.map` decodes a message *and* encodes it as finished row groups (`_parquet_groups`: one
``pyarrow.parquet.ParquetWriter`` is serial). It appends them to its own file or, when partitioning, to one file per
message in its partition directory. With ``single_file`` the consuming thread appends the row groups of all workers.
"""

from __future__ import annotations

import array
import base64
import hashlib
import json
import os
import shutil
import threading
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, cast
from urllib.parse import quote

import pyarrow as pa
import pyarrow.parquet as pq

from . import (
    _gridmeta,
    _longitudes,
    _names,
    _parquet_groups,
    _variables,
    _zarr_locations,
)
from . import geometry as _geometry
from . import h3 as _h3
from ._reader import IDENTITY_COLUMNS
from ._table_requirements import IDENTITY

if TYPE_CHECKING:
    from ._reader import _BaseReader

_FLOAT_COLUMNS = _names.FLOAT_COLUMNS
_VALUE_COLUMNS = _names.VALUE_COLUMNS
_MAX_REMEMBERED_GRIDS = 16
#: A file of one message with fewer rows is written by pyarrow alone: a footer of our own costs more than it saves
_SMALL_FILE_ROWS = 2**17


@dataclass(frozen=True)
class ParquetResult:
    """What `GribReader.to_parquet` wrote.

    Attributes
    ----------
    path : str
        The file (``single_file=True``) or the dataset directory.
    files : list of str
        Every Parquet file written, sorted, as paths below ``path`` (the dataset directory) or ``[path]``.
    rows : int
        Rows written to the values / long table (the ``grid`` table of the normalized layout is not counted).
    messages : int
        Number of messages written.
    """

    path: str
    files: list[str]
    rows: int
    messages: int


def grid_entry(info: dict[str, Any], key: str | None, points: int, grid_id: int | None = None) -> dict[str, Any] | None:
    """One entry of ``gribtoarrow:grids`` (see `_gridmeta`) from what the reader says of the grid (`_export_grid`); None
    if the written columns have no coordinates to key it by."""
    if key is None:
        return None
    entry: dict[str, Any] = {
        "key": key,
        "gridType": info.get("gridType"),
        "Ni": info.get("Ni"),
        "Nj": info.get("Nj"),
        "points": points,
        "radius_km": info.get("radius_km"),
    }
    if grid_id is not None:
        entry["grid_id"] = grid_id
    return entry


@dataclass
class _Described:
    """The metadata of one message: its grid entry and its identity (message id, ``forecast_date`` / ``modelNo``)."""

    grid: dict[str, Any] | None = None
    message: tuple[int, dict[str, Any]] | None = None


class _Meta:
    """The grids and messages recorded in one file, written to its footer when the file is closed."""

    def __init__(self) -> None:
        self._grids: dict[str, dict[str, Any]] = {}
        self._messages: dict[str, dict[str, Any]] = {}

    def add(self, described: _Described | None) -> None:
        if described is None:
            return
        if described.grid is not None:
            self._grids.setdefault(json.dumps(described.grid, sort_keys=True), described.grid)
        if described.message is not None:
            self._messages[str(described.message[0])] = described.message[1]

    def key_values(self) -> dict[bytes, bytes]:
        out: dict[bytes, bytes] = {}
        if self._grids:
            out[_gridmeta.GRIDS_KEY] = json.dumps(list(self._grids.values())).encode()
        if self._messages:
            out[_gridmeta.MESSAGES_KEY] = json.dumps(self._messages).encode()
        return out


def _close(writer: _parquet_groups.GroupWriter, meta: _Meta | None) -> None:
    """Closes a writer, with the metadata of the file in its footer."""
    values = meta.key_values() if meta is not None else {}
    if values:
        writer.add_key_value_metadata(values)
    writer.close()


def _with_metadata(table: pa.Table, described: _Described | None) -> pa.Table:
    """``table`` with the metadata of ``described`` in its schema (the files written whole)."""
    if described is None:
        return table
    meta = _Meta()
    meta.add(described)
    values = meta.key_values()
    if not values:
        return table
    return table.replace_schema_metadata({**(table.schema.metadata or {}), **values})


@dataclass
class _Slot:
    """The file a worker thread is appending row groups to."""

    index: int
    writer: _parquet_groups.GroupWriter | None = None
    rows: int = 0
    roll: int = 0
    meta: _Meta = field(default_factory=_Meta)


@dataclass
class _Options:
    compression: str
    compression_level: int | None
    byte_stream_split: bool
    float32: bool
    row_group_size: int | None
    max_rows_per_file: int | None
    geometry: _geometry.Encoding | None = None
    extra: dict[str, object] = field(default_factory=dict)

    def writer_kwargs(self, schema: pa.Schema) -> dict[str, object]:
        floats = [n for n in schema.names if pa.types.is_floating(schema.field(n).type)]
        counters = [n for n in schema.names if n == "point"]  # 0, 1, 2, ...: deltas of 1 cost almost nothing
        # BYTE_STREAM_SPLIT needs the dictionary off for those columns (pyarrow falls back from a dictionary by
        # itself when it does not pay, but only after trying)
        # WKB points are all distinct: a dictionary would only be tried and dropped
        binary = [n for n in schema.names if schema.field(n).type in (pa.binary(), pa.large_binary())]
        plain = counters + binary + (floats if self.byte_stream_split else [])
        kwargs: dict[str, object] = {
            "compression": self.compression,
            "compression_level": self.compression_level,
            "use_dictionary": [n for n in schema.names if n not in plain],
        }
        encodings = {n: "DELTA_BINARY_PACKED" for n in counters}
        if self.byte_stream_split:
            encodings.update({n: "BYTE_STREAM_SPLIT" for n in floats})
        if encodings:
            kwargs["column_encoding"] = encodings
        return kwargs


#: Parquet key-value metadata of a file of a partitioned export: its partition keys, which are not columns of the file
#: (they are in the directory names). ``PARTITION_KEYS`` is JSON for people ({"shortName": "2t", "step": 6}),
#: ``PARTITION_TABLE`` the same as a one-row Arrow table (IPC stream, base64), which keeps the exact types: a file moved
#: out of its directory still says what it holds (`partition_keys`).
PARTITION_KEYS = b"gribtoarrow:partition"
PARTITION_TABLE = b"gribtoarrow:partition.arrow"


def _without_keys(table: pa.Table, keys: Sequence[str]) -> pa.Table:
    """``table`` without its partition ``keys`` columns, which go to the schema metadata (see `PARTITION_KEYS`)."""
    present = [k for k in keys if k in table.column_names]
    if not present:
        return table
    row = table.select(present).slice(0, 1)
    row = pa.table([c.cast(c.type.value_type) if pa.types.is_dictionary(c.type) else c for c in row.columns], names=present)
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, row.schema) as stream:
        stream.write_table(row)
    readable = {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in row.to_pylist()[0].items()} if row.num_rows else {}
    metadata = dict(table.schema.metadata or {})
    metadata[PARTITION_KEYS] = json.dumps(readable, default=str).encode()
    metadata[PARTITION_TABLE] = base64.b64encode(sink.getvalue().to_pybytes())
    return table.drop_columns(present).replace_schema_metadata(metadata)


def partition_keys(metadata: dict[bytes, bytes] | None) -> pa.Table | None:
    """The partition keys of a file of a partitioned export, from its schema metadata, as a one-row table (None if it
    has none)."""
    encoded = (metadata or {}).get(PARTITION_TABLE)
    if encoded is None:
        return None
    return pa.ipc.open_stream(pa.py_buffer(base64.b64decode(encoded))).read_all()


class _DatasetWriter:
    """Writes the tables of messages from many threads into a staging directory (or file)."""

    def __init__(self, staging: str, options: _Options, single_file: bool, partition_by: Sequence[str]) -> None:
        self.staging = staging
        self.options = options
        self.single_file = single_file
        self.partition_by = tuple(partition_by)
        self._lock = threading.Lock()
        self._local = threading.local()
        self._slots: list[_Slot] = []
        self._rows = 0
        self._messages = 0
        # single file mode: one writer, fed in file order by the consuming thread
        self._file_writer: _parquet_groups.GroupWriter | None = None
        self._file_meta = _Meta()
        # the coordinates and the locations are the same columns in every message of a grid
        self._shared = _parquet_groups.ColumnCache(exclude=_VALUE_COLUMNS)
        #: every grid entry of every message written (the normalized layout's ``grids/`` table is made of them)
        self.grid_entries: list[dict[str, Any]] = []

    # -- bookkeeping ------------------------------------------------------------------------------------------
    def count(self, rows: int) -> None:
        with self._lock:
            self._rows += rows
            self._messages += 1

    @property
    def rows(self) -> int:
        return self._rows

    @property
    def messages(self) -> int:
        return self._messages

    # -- writing ----------------------------------------------------------------------------------------------
    def _cast(self, table: pa.Table) -> pa.Table:
        if not self.options.float32:
            return table
        for name in _VALUE_COLUMNS:
            if name in table.column_names:
                i = table.schema.get_field_index(name)
                table = table.set_column(i, name, table.column(name).cast(pa.float32()))
        return table

    def write(
        self,
        table: pa.Table,
        subdir: str,
        partition_dir: str | None,
        message_id: int,
        described: _Described | None = None,
    ) -> None:
        """Write one message's table (called from worker threads); ``described``: what the file records of it."""
        table = self._cast(table)
        if described is not None and described.grid is not None:
            with self._lock:
                self.grid_entries.append(described.grid)
        if partition_dir is not None:
            table = _with_metadata(table, described)
            # the key columns live in the directory names only (as in pyarrow.dataset.write_dataset): a column in
            # the files could not agree with both of the types that readers infer from the names (pq.read_table
            # infers a dictionary, pyarrow.dataset / polars / duckdb a string or an integer)
            table = _without_keys(table, self.partition_by)
        kwargs = self.options.writer_kwargs(table.schema)
        if partition_dir is not None:
            directory = os.path.join(self.staging, subdir, partition_dir)
            os.makedirs(directory, exist_ok=True)
            path = os.path.join(directory, f"part-{message_id:08d}.parquet")
            if table.num_rows < _SMALL_FILE_ROWS:
                size = self.options.row_group_size or max(table.num_rows, 1)
                pq.write_table(table, path, row_group_size=size, **kwargs)  # type: ignore[arg-type]
                return
            encoded = self.encode(table)
            whole = _parquet_groups.GroupWriter(path, table.schema, **kwargs)
            try:
                whole.write(encoded)
            finally:
                whole.close()
            return
        encoded = self.encode(table)
        slot: _Slot | None = getattr(self._local, "slot", None)
        if slot is None:
            with self._lock:
                slot = _Slot(index=len(self._slots))
                self._slots.append(slot)
            self._local.slot = slot
        limit = self.options.max_rows_per_file
        if slot.writer is not None and limit is not None and slot.rows >= limit:
            writer, slot.writer = slot.writer, None
            _close(writer, slot.meta)
            slot.rows = 0
            slot.roll += 1
        if slot.writer is None:
            directory = os.path.join(self.staging, subdir)
            os.makedirs(directory, exist_ok=True)
            name = f"part-{slot.index:03d}-{slot.roll:04d}.parquet"
            slot.meta = _Meta()
            slot.writer = _parquet_groups.GroupWriter(os.path.join(directory, name), table.schema, **kwargs)
        slot.writer.write(encoded)
        slot.meta.add(described)
        slot.rows += table.num_rows

    def encode(self, table: pa.Table) -> _parquet_groups.Encoded:
        """The row groups of a table (called from worker threads)."""
        kwargs = self.options.writer_kwargs(table.schema)
        return _parquet_groups.encode(table, self.options.row_group_size, self._shared, **kwargs)

    def encode_single(self, table: pa.Table) -> _parquet_groups.Encoded:
        return self.encode(self._cast(table))

    def write_single(self, encoded: _parquet_groups.Encoded, described: _Described | None = None) -> None:
        """Append to the single file, in file order (called from the consuming thread)."""
        if self._file_writer is None:
            self._file_meta = _Meta()
            self._file_writer = _parquet_groups.GroupWriter(
                self.staging, encoded.schema, **self.options.writer_kwargs(encoded.schema)
            )
        self._file_writer.write(encoded)
        self._file_meta.add(described)

    def close(self) -> None:
        errors: list[BaseException] = []
        for slot in self._slots:
            if slot.writer is not None:
                writer, slot.writer = slot.writer, None
                try:
                    _close(writer, slot.meta)
                except BaseException as e:  # noqa: BLE001 - close every writer, then raise the first problem
                    errors.append(e)
        if self._file_writer is not None:
            writer, self._file_writer = self._file_writer, None
            try:
                _close(writer, self._file_meta)
            except BaseException as e:  # noqa: BLE001
                errors.append(e)
        if errors:
            raise errors[0]


class _Grids:
    """Assigns a stable id to every distinct grid and writes each grid's coordinates once (normalized layout)."""

    def __init__(
        self,
        writer: _DatasetWriter,
        reader: Any,
        geometry: _geometry.Encoding | None = None,
        names: _names.ColumnNames = "legacy",
        longitudes: _longitudes.Longitudes = "normalised",
        h3_resolution: _h3.H3Resolution | None = None,
        annotate: bool = True,
    ) -> None:
        self._writer = writer
        self._reader = reader
        self._annotate = annotate
        self._geometry = geometry
        self._h3_resolution = h3_resolution
        self._names = names
        self._longitudes = longitudes
        self._lock = threading.Lock()
        self._by_buffer: dict[tuple[int, int, int, float | None], tuple[int, pa.Array, pa.Array]] = {}
        self._written: set[int] = set()
        self._points: dict[int, pa.Array] = {}
        #: the key (`_gridmeta.table_key`) of each grid as written to grid/, set when its file is: the first thread to
        #: see a grid writes it, the others wait for the key
        self._keys: dict[int, str | None] = {}
        self._ready: dict[int, threading.Event] = {}

    @staticmethod
    def _content_id(lat: pa.Array, lon: pa.Array, radius: float | None = None) -> int:
        digest = hashlib.blake2b(digest_size=8)
        digest.update(len(lat).to_bytes(8, "little"))
        if radius is not None and radius != _zarr_locations.DEFAULT_RADIUS_KM:
            digest.update(repr(radius).encode())  # one id per earth shape: grids= has a radius for each grid_id
        for column in (lat, lon):
            digest.update(memoryview(column.buffers()[1]))
        return int.from_bytes(digest.digest(), "little") >> 1

    @staticmethod
    def _flat(column: pa.ChunkedArray) -> pa.Array:
        # combine_chunks copies even a single chunk, which would also defeat the buffer address lookup
        return column.chunk(0) if column.num_chunks == 1 else column.combine_chunks()

    def points(self, n: int) -> pa.Array:
        with self._lock:
            points = self._points.get(n)
            if points is None:
                if array.array("I").itemsize != 4:  # pragma: no cover
                    raise RuntimeError("unsupported platform: unsigned int is not 32 bits")
                points = pa.Array.from_buffers(pa.uint32(), n, [None, pa.py_buffer(array.array("I", range(n)))])
                self._points[n] = points
            return points

    def grid_id(self, table: pa.Table, message: Any = None) -> int:
        """The id of the grid of ``table`` (its Latitudes / Longitudes); writes the grid the first time it is seen."""
        lat = self._flat(table.column(_names.GRID_LATITUDE))
        lon = self._flat(table.column(_names.GRID_LONGITUDE))
        n = len(lat)
        # the geometry of a grid is computed once per reader and shared by its messages, so the buffer address
        # identifies it for free; a content hash (computed once per distinct buffer) gives the stable id
        info = self._reader._export_grid(message) if message is not None else None
        radius = None if info is None else info.get("radius_km")
        key = (lat.buffers()[1].address, lon.buffers()[1].address, n, radius)
        with self._lock:
            known = self._by_buffer.get(key)
            if known is not None:
                return known[0]
            gid = self._content_id(lat, lon, radius)
            # keep the arrays alive so that the address cannot be reused by another grid
            self._by_buffer[key] = (gid, lat, lon)
            while len(self._by_buffer) > _MAX_REMEMBERED_GRIDS:  # bounded even if a reader never shares geometry
                del self._by_buffer[next(iter(self._by_buffer))]
            first = gid not in self._written
            self._written.add(gid)
            if first:
                self._ready[gid] = threading.Event()
        if first:
            try:
                self._write_grid(gid, n, lat, lon, message)
            finally:
                self._ready[gid].set()
        return gid

    def key(self, gid: int) -> str | None:
        """The key of grid ``gid`` once its file is written (waits for the thread which writes it)."""
        with self._lock:
            ready = self._ready.get(gid)
        if ready is not None:
            ready.wait()
        return self._keys.get(gid)

    def _write_grid(self, gid: int, n: int, lat: pa.Array, lon: pa.Array, message: Any) -> None:
        grid = pa.table(
            {
                "grid_id": pa.repeat(pa.scalar(gid, pa.int64()), n),
                "point": self.points(n),
                _names.GRID_LATITUDE: lat,
                _names.GRID_LONGITUDE: lon,
            }
        )
        if self._geometry is not None:
            if _geometry._is_polygon(self._geometry):
                grid = self._reader._geometry_table(
                    grid, self._geometry, "location", message
                )
            else:
                grid = _geometry.add_geometry(grid, cast(Any, self._geometry))
        grid = self._reader._h3_table(grid, self._h3_resolution, field=message)
        grid = _names.apply(grid, self._names, self._longitudes)
        key = _gridmeta.table_key_of(grid)
        self._keys[gid] = key
        info = self._reader._export_grid(message) if self._annotate and message is not None else None
        entry = None if info is None else grid_entry(info, key, n, gid)
        if entry is not None:
            grid = grid.replace_schema_metadata(
                {**(grid.schema.metadata or {}), _gridmeta.GRIDS_KEY: json.dumps([entry]).encode()}
            )
        directory = os.path.join(self._writer.staging, "grid")
        os.makedirs(directory, exist_ok=True)
        pq.write_table(
            grid,
            os.path.join(directory, f"grid-{gid:016x}.parquet"),
            row_group_size=max(n, 1),
            **self._writer.options.writer_kwargs(grid.schema),  # type: ignore[arg-type]
        )


class _Annotator:
    """Describes the grid and the identity of each message for the metadata of the files (`_gridmeta`)."""

    def __init__(self, reader: Any, grids: _Grids | None) -> None:
        self._reader = reader
        self._grids = grids
        self._lock = threading.Lock()
        #: the keys of the grids seen, by the addresses of the coordinate buffers (a reader shares the geometry of a
        #: grid between its messages, so most messages need no hash); the arrays are held so the addresses stay theirs
        self._known: dict[tuple[int, ...], tuple[str | None, list[pa.Array]]] = {}

    def _key(self, table: pa.Table) -> str | None:
        names = _gridmeta.coordinate_names(table.column_names)
        if names is None:
            return None
        arrays = [table.column(n) for n in names if n is not None]
        if any(a.num_chunks != 1 for a in arrays):
            return _gridmeta.table_key_of(table)
        flat = [a.chunk(0) for a in arrays]
        buffers = [a.buffers()[1] for a in flat]
        if any(b is None for b in buffers):
            return _gridmeta.table_key_of(table)
        address = (*(b.address for b in buffers if b is not None), len(flat[0]), *(a.offset for a in flat))
        with self._lock:
            known = self._known.get(address)
        if known is not None:
            return known[0]
        key = _gridmeta.table_key_of(table)
        with self._lock:
            self._known[address] = (key, flat)
            while len(self._known) > _MAX_REMEMBERED_GRIDS:
                del self._known[next(iter(self._known))]
        return key

    def describe(self, message: Any, table: pa.Table, grid_id: int | None = None, points: int | None = None) -> _Described:
        """What the file records of ``message``, whose rows ``table`` is (the columns as written). A normalized layout
        has the coordinates in grid/: its ``grid_id`` and the ``points`` of the message stand in for them."""
        reader = self._reader
        described = _Described()
        info = reader._export_grid(message)
        if info is not None:
            key = self._key(table) if grid_id is None else (self._grids.key(grid_id) if self._grids else None)
            described.grid = grid_entry(info, key, table.num_rows if points is None else points, grid_id)
        columns = set(table.column_names)
        if "message_id" in columns:
            identity = dict(reader._export_message(message))
            for field_name, role in (("forecast_date", "reference_time"), ("modelNo", "member")):
                if any(n in columns for n in IDENTITY[role]):
                    identity.pop(field_name, None)
            entry: dict[str, Any] = {}
            if "forecast_date" in identity:
                when = identity["forecast_date"]
                entry["forecast_date"] = None if when is None else when.isoformat()
            if "modelNo" in identity:
                entry["modelNo"] = identity["modelNo"]
            # the radius of this message: two messages on the same coordinates can be on different earth shapes, which
            # one entry per grid can not say
            if info is not None and info.get("radius_km") is not None:
                entry["radius_km"] = info["radius_km"]
            if entry:
                described.message = (reader._field_id(message), entry)
        return described


def _partition_dir(
    reader: _BaseReader[Any],
    message: Any,
    keys: Sequence[str],
    identity: bool = False,
    named: dict[str, str | None] | None = None,
) -> str:
    parts = []
    for key in keys:
        if identity and key in IDENTITY_COLUMNS:  # the run and member columns which identity_columns writes
            value = reader._export_message(message).get(key)
        elif named is not None and key in named:  # the columns which variable_names adds
            value = named[key]
        else:
            value = reader._raw_key(message, key)
        if value is None:
            raise ValueError(f"partition_by key {key!r} was not found in message {reader._field_id(message)}")
        parts.append(f"{quote(key, safe='')}={quote(str(value), safe='')}")
    return os.path.join(*parts)


def _remove(path: str) -> None:
    if os.path.isdir(path) and not os.path.islink(path):
        shutil.rmtree(path, ignore_errors=True)
    elif os.path.lexists(path):
        try:
            os.remove(path)
        except OSError:
            pass


def to_parquet(
    reader: _BaseReader[Any],
    path: str | os.PathLike[str],
    *,
    max_workers: int | None,
    partition_by: Sequence[str] | None,
    layout: Literal["long", "normalized"],
    with_locations: bool | None,
    single_file: bool,
    existing: Literal["error", "overwrite"],
    compression: str,
    compression_level: int | None,
    byte_stream_split: bool,
    float32: bool,
    row_group_size: int | None,
    max_rows_per_file: int | None,
    prefetch: int | None,
    geometry: _geometry.Encoding | None = None,
    geometry_point: _geometry.Point = "location",
    h3_resolution: _h3.H3Resolution | None = None,
    h3_method: _h3.H3Method = "point",
    names: _names.ColumnNames = "legacy",
    longitudes: _longitudes.Longitudes = "normalised",
    missing: Any = "null",
    identity_columns: bool = False,
    namer: _variables.Namer | None = None,
) -> ParquetResult:

    if layout not in ("long", "normalized"):
        raise ValueError(f"layout must be 'long' or 'normalized', not {layout!r}")
    if existing not in ("error", "overwrite"):
        raise ValueError(f"existing must be 'error' or 'overwrite', not {existing!r}")
    keys = list(partition_by or ())
    if isinstance(partition_by, str):
        raise TypeError("partition_by must be a sequence of key names, not a single string")
    if any(not isinstance(k, str) or not k for k in keys):
        raise ValueError("partition_by must contain non-empty key names")
    if single_file and (keys or layout == "normalized"):
        raise ValueError("single_file=True cannot be combined with partition_by or layout='normalized'")
    if max_rows_per_file is not None and max_rows_per_file < 1:
        raise ValueError("max_rows_per_file must be at least 1")
    if row_group_size is not None and row_group_size < 1:
        raise ValueError("row_group_size must be at least 1")
    if geometry is not None:
        _geometry._check_encoding(
            geometry, polygons=getattr(reader, "_cell_polygons", False)
        )
    _geometry._check_point(geometry_point)
    h3_resolution = _h3._check_reader_resolution(h3_resolution)
    conservative = _h3._check_method(h3_method) == "conservative"
    if conservative:
        reader._check_conservative(h3_resolution, with_locations, geometry)
        if layout == "normalized":
            raise ValueError(
                "h3_method='conservative' gives one row per hexagon, not per grid point: it can not be combined "
                "with layout='normalized'"
            )
    use_locations = reader._selects_points() if with_locations is None else with_locations
    if layout == "normalized" and use_locations:
        raise ValueError("layout='normalized' needs the whole grid, so it cannot be combined with locations")

    target = os.path.abspath(os.fspath(path))
    if os.path.lexists(target) and existing == "error":
        raise FileExistsError(f"{target} already exists (pass existing='overwrite' to replace it)")
    parent = os.path.dirname(target)
    os.makedirs(parent, exist_ok=True)
    staging = os.path.join(parent, f".{os.path.basename(target)}.tmp-{uuid.uuid4().hex[:8]}")

    options = _Options(
        compression, compression_level, byte_stream_split, float32, row_group_size, max_rows_per_file, geometry
    )
    writer = _DatasetWriter(staging, options, single_file, keys)
    # the rows of a table of locations or of hexagons are not the grid: nothing to record
    annotate = not (use_locations or conservative)
    grids = (
        _Grids(writer, reader, geometry, names, longitudes, h3_resolution, annotate) if layout == "normalized" else None
    )
    annotator = _Annotator(reader, grids) if annotate else None
    # in the normalized layout the points belong to the grid table, not to every message's values
    row_geometry = None if grids is not None else geometry
    subdir = "values" if layout == "normalized" else ""

    def work(message: Any) -> tuple[_parquet_groups.Encoded, _Described | None] | None:
        if conservative:
            assert h3_resolution is not None
            table = reader._conservative_table(message, h3_resolution, namer)
        else:
            table = reader._field_table(
                message, use_locations, missing, identity_columns=identity_columns, namer=namer
            )
            if row_geometry is not None:
                table = reader._geometry_table(table, row_geometry, geometry_point, message)
            if grids is None:
                table = reader._h3_table(table, h3_resolution, field=message)
        named = None
        if namer is not None and keys:
            named = dict(zip(("variable", "units"), reader._named(message, use_locations, namer), strict=True))
        partition = _partition_dir(reader, message, keys, identity_columns, named) if keys else None
        described: _Described | None = None
        if single_file:
            table = _names.apply(table, names, longitudes)  # appended by the consumer in file order
            return writer.encode_single(table), None if annotator is None else annotator.describe(message, table)
        gid = points = None
        if grids is not None:
            gid = grids.grid_id(table, message)
            n = points = table.num_rows
            i = table.schema.get_field_index(_names.GRID_LATITUDE)
            table = table.remove_column(i).remove_column(i)  # Latitudes, Longitudes (adjacent)
            i = table.schema.get_field_index(_names.GRID_VALUE)
            table = table.add_column(i, "grid_id", pa.repeat(pa.scalar(gid, pa.int64()), n))
            table = table.add_column(i + 1, "point", grids.points(n))
        table = _names.apply(table, names, longitudes)
        if annotator is not None:
            described = annotator.describe(message, table, gid, points)
        writer.write(table, subdir, partition, reader._field_id(message), described)
        writer.count(table.num_rows)
        return None

    try:
        for done in reader.map(work, max_workers=max_workers, prefetch=prefetch):
            if done is not None:
                encoded, described = done
                writer.write_single(encoded, described)
                writer.count(encoded.rows)
        writer.close()
        if single_file and writer.messages == 0:
            # an empty file with the to_table schema, so that readers still get the columns

            if conservative:
                empty = reader._empty_conservative_table()
                if namer is not None:
                    empty = _variables.add_columns(empty, "", "")
            else:
                empty = reader._empty_table(use_locations)
                if identity_columns:
                    empty = reader._with_identity_columns(empty)
                if namer is not None:
                    empty = _variables.add_columns(empty, "", "")
                if row_geometry is not None:
                    empty = _geometry._for_reader(empty, row_geometry, geometry_point)
                empty = reader._h3_table(empty, h3_resolution if grids is None else None)
            writer.write_single(writer.encode_single(_names.apply(empty, names, longitudes)))
            writer.close()
        if not single_file and not os.path.isdir(staging):
            os.makedirs(staging)
        if layout == "normalized":
            for sub in ("grid", "values", "grids"):
                os.makedirs(os.path.join(staging, sub), exist_ok=True)
            # the grid table: the entries of the footers, merged as a reader merges them, one row per grid
            entries = _gridmeta.TableMetadata([{_gridmeta.GRIDS_KEY: json.dumps(writer.grid_entries).encode()}])
            pq.write_table(entries.grid_table(True), os.path.join(staging, "grids", "grids.parquet"), compression=compression)
        _publish(staging, target, existing)
    except BaseException:
        try:
            writer.close()
        except BaseException:  # noqa: BLE001 - the original exception matters
            pass
        _remove(staging)
        raise

    if single_file:
        files = [target]
    else:
        # (the grid table under grids/ is a side table, not a part of the data: it is not listed)
        skipped = os.path.join(target, "grids") if layout == "normalized" else None
        files = sorted(
            os.path.join(root, f)
            for root, _, names in os.walk(target)
            if skipped is None or root != skipped
            for f in names
            if f.endswith(".parquet")
        )
    return ParquetResult(path=target, files=files, rows=writer.rows, messages=writer.messages)


def _publish(staging: str, target: str, existing: str) -> None:
    """Move the finished staging output to ``target`` (a rename: all or nothing)."""
    if not os.path.lexists(target):
        os.rename(staging, target)
        return
    if existing == "error":
        raise FileExistsError(f"{target} was created while writing (pass existing='overwrite' to replace it)")
    backup = f"{staging}.old"
    os.rename(target, backup)
    try:
        os.rename(staging, target)
    except BaseException:
        os.rename(backup, target)  # put the old data back
        raise
    _remove(backup)
