"""Parallel Parquet export (`GribReader.to_parquet`).

pyarrow's Parquet writer encodes and compresses with the GIL released, but one ``ParquetWriter`` is serial and
pyarrow does not expose Arrow C++'s multi-threaded column encoding for writing. So the parallelism here comes from
writing several files at once: every worker thread of `GribReader.map` decodes a message *and* writes it, either to
its own file (one row group per message) or, when partitioning, to one file per message in its partition directory.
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

from . import _longitudes, _names
from . import geometry as _geometry
from . import h3 as _h3

if TYPE_CHECKING:
    from ._reader import _BaseReader

_FLOAT_COLUMNS = _names.FLOAT_COLUMNS
_VALUE_COLUMNS = _names.VALUE_COLUMNS
_MAX_REMEMBERED_GRIDS = 16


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


@dataclass
class _Slot:
    """The file a worker thread is appending row groups to."""

    index: int
    writer: pq.ParquetWriter | None = None
    rows: int = 0
    roll: int = 0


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
        self._file_writer: pq.ParquetWriter | None = None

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

    def write(self, table: pa.Table, subdir: str, partition_dir: str | None, message_id: int) -> None:
        """Write one message's table (called from worker threads)."""
        table = self._cast(table)
        if partition_dir is not None:
            # the key columns live in the directory names only (as in pyarrow.dataset.write_dataset): a column in
            # the files could not agree with both of the types that readers infer from the names (pq.read_table
            # infers a dictionary, pyarrow.dataset / polars / duckdb a string or an integer)
            table = _without_keys(table, self.partition_by)
        kwargs = self.options.writer_kwargs(table.schema)
        if partition_dir is not None:
            directory = os.path.join(self.staging, subdir, partition_dir)
            os.makedirs(directory, exist_ok=True)
            pq.write_table(
                table,
                os.path.join(directory, f"part-{message_id:08d}.parquet"),
                row_group_size=self.options.row_group_size or max(table.num_rows, 1),
                **kwargs,  # type: ignore[arg-type]
            )
            return
        slot: _Slot | None = getattr(self._local, "slot", None)
        if slot is None:
            with self._lock:
                slot = _Slot(index=len(self._slots))
                self._slots.append(slot)
            self._local.slot = slot
        limit = self.options.max_rows_per_file
        if slot.writer is not None and limit is not None and slot.rows >= limit:
            slot.writer.close()
            slot.writer = None
            slot.rows = 0
            slot.roll += 1
        if slot.writer is None:
            directory = os.path.join(self.staging, subdir)
            os.makedirs(directory, exist_ok=True)
            name = f"part-{slot.index:03d}-{slot.roll:04d}.parquet"
            slot.writer = pq.ParquetWriter(os.path.join(directory, name), table.schema, **kwargs)  # type: ignore[arg-type]
        slot.writer.write_table(table, row_group_size=self.options.row_group_size or max(table.num_rows, 1))
        slot.rows += table.num_rows

    def write_single(self, table: pa.Table) -> None:
        table = self._cast(table)
        if self._file_writer is None:
            self._file_writer = pq.ParquetWriter(
                self.staging,
                table.schema,
                **self.options.writer_kwargs(table.schema),  # type: ignore[arg-type]
            )
        self._file_writer.write_table(table, row_group_size=self.options.row_group_size or max(table.num_rows, 1))

    def close(self) -> None:
        errors: list[BaseException] = []
        for slot in self._slots:
            if slot.writer is not None:
                try:
                    slot.writer.close()
                except BaseException as e:  # noqa: BLE001 - close every writer, then raise the first problem
                    errors.append(e)
                slot.writer = None
        if self._file_writer is not None:
            try:
                self._file_writer.close()
            except BaseException as e:  # noqa: BLE001
                errors.append(e)
            self._file_writer = None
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
    ) -> None:
        self._writer = writer
        self._reader = reader
        self._geometry = geometry
        self._h3_resolution = h3_resolution
        self._names = names
        self._longitudes = longitudes
        self._lock = threading.Lock()
        self._by_buffer: dict[tuple[int, int, int], tuple[int, pa.Array, pa.Array]] = {}
        self._written: set[int] = set()
        self._points: dict[int, pa.Array] = {}

    @staticmethod
    def _content_id(lat: pa.Array, lon: pa.Array) -> int:
        digest = hashlib.blake2b(digest_size=8)
        digest.update(len(lat).to_bytes(8, "little"))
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
        key = (lat.buffers()[1].address, lon.buffers()[1].address, n)
        with self._lock:
            known = self._by_buffer.get(key)
            if known is not None:
                return known[0]
            gid = self._content_id(lat, lon)
            # keep the arrays alive so that the address cannot be reused by another grid
            self._by_buffer[key] = (gid, lat, lon)
            while len(self._by_buffer) > _MAX_REMEMBERED_GRIDS:  # bounded even if a reader never shares geometry
                del self._by_buffer[next(iter(self._by_buffer))]
            first = gid not in self._written
            self._written.add(gid)
        if first:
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
            directory = os.path.join(self._writer.staging, "grid")
            os.makedirs(directory, exist_ok=True)
            pq.write_table(
                grid,
                os.path.join(directory, f"grid-{gid:016x}.parquet"),
                row_group_size=max(n, 1),
                **self._writer.options.writer_kwargs(grid.schema),  # type: ignore[arg-type]
            )
        return gid


def _partition_dir(reader: _BaseReader[Any], message: Any, keys: Sequence[str]) -> str:
    parts = []
    for key in keys:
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
    grids = _Grids(writer, reader, geometry, names, longitudes, h3_resolution) if layout == "normalized" else None
    # in the normalized layout the points belong to the grid table, not to every message's values
    row_geometry = None if grids is not None else geometry
    subdir = "values" if layout == "normalized" else ""

    def work(message: Any) -> pa.Table | None:
        if conservative:
            assert h3_resolution is not None
            table = reader._conservative_table(message, h3_resolution)
        else:
            table = reader._field_table(message, use_locations, missing)
            if row_geometry is not None:
                table = reader._geometry_table(table, row_geometry, geometry_point, message)
            if grids is None:
                table = reader._h3_table(table, h3_resolution, field=message)
        partition = _partition_dir(reader, message, keys) if keys else None
        if single_file:
            return _names.apply(table, names, longitudes)  # written by the consumer in file order
        if grids is not None:
            gid = grids.grid_id(table, message)
            n = table.num_rows
            i = table.schema.get_field_index(_names.GRID_LATITUDE)
            table = table.remove_column(i).remove_column(i)  # Latitudes, Longitudes (adjacent)
            i = table.schema.get_field_index(_names.GRID_VALUE)
            table = table.add_column(i, "grid_id", pa.repeat(pa.scalar(gid, pa.int64()), n))
            table = table.add_column(i + 1, "point", grids.points(n))
        table = _names.apply(table, names, longitudes)
        writer.write(table, subdir, partition, reader._field_id(message))
        writer.count(table.num_rows)
        return None

    try:
        for table in reader.map(work, max_workers=max_workers, prefetch=prefetch):
            if table is not None:
                writer.write_single(table)
                writer.count(table.num_rows)
        writer.close()
        if single_file and writer.messages == 0:
            # an empty file with the to_table schema, so that readers still get the columns

            if conservative:
                empty = reader._empty_conservative_table()
            else:
                empty = reader._empty_table(use_locations)
                if row_geometry is not None:
                    empty = _geometry._for_reader(empty, row_geometry, geometry_point)
                empty = reader._h3_table(empty, h3_resolution if grids is None else None)
            writer.write_single(_names.apply(empty, names, longitudes))
            writer.close()
        if not single_file and not os.path.isdir(staging):
            os.makedirs(staging)
        if layout == "normalized":
            for sub in ("grid", "values"):
                os.makedirs(os.path.join(staging, sub), exist_ok=True)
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
        files = sorted(
            os.path.join(root, f) for root, _, names in os.walk(target) for f in names if f.endswith(".parquet")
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
