"""Parquet row groups encoded in worker threads and appended to a file by one of them (used by `_parquet`).

Two things make ``pyarrow.parquet.ParquetWriter`` slow for the tables of messages:

- Most columns hold one value per message (``message_id``, ``shortName``, ``datetime``, ...), and pyarrow hashes every row
  of them: more than half of the time of an export. In the file such a column is a dictionary of one value and one run
  ("the first value, n times"), so `encode` writes these few bytes itself, whatever the number of rows.
- One writer is serial. Here `encode`, the expensive part, runs in any thread and gives the bytes of finished row groups;
  `GroupWriter` only appends them and writes the footer.

- The messages of a grid share columns: the coordinates of a full decode; the locations, their nearest points and distances. They
  are the same Arrow buffers in every table, so a `ColumnCache` keeps their encoded pages for the next message.

pyarrow still encodes every other column, and anything unusual about a constant column (a null, an unexpected page) leaves
it to pyarrow as well. What this module writes itself is the pages of the constant columns and the footer, which is made of
the parts of pyarrow's footers with the offsets moved. The footer is a Thrift struct in the compact protocol:
https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift
"""

from __future__ import annotations

import functools
import os
import struct
import threading
from collections import OrderedDict
from collections.abc import Collection
from concurrent.futures import Future
from dataclasses import dataclass
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from . import _core

# -- Thrift compact protocol --------------------------------------------------------------------------------------
# A struct is {field id: (type, value)}, a list is (element type, [values]). Unknown fields survive a round trip.
_TRUE, _FALSE, _BYTE, _I16, _I32, _I64, _DOUBLE, _BINARY, _LIST, _SET, _MAP, _STRUCT = range(1, 13)
Struct = dict[int, tuple[int, Any]]


def _read_varint(data: memoryview, at: int) -> tuple[int, int]:
    result = shift = 0
    while True:
        byte = data[at]
        at += 1
        result |= (byte & 0x7F) << shift
        if byte < 0x80:
            return result, at
        shift += 7


def _varint(n: int) -> bytes:
    out = bytearray()
    while n > 0x7F:
        out.append(n & 0x7F | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)


def _zigzag(n: int) -> bytes:
    return _varint(n << 1 if n >= 0 else (-n << 1) - 1)


def _read(data: memoryview, at: int, kind: int) -> tuple[Any, int]:
    if kind in (_I16, _I32, _I64):
        n, at = _read_varint(data, at)
        return (n >> 1) ^ -(n & 1), at
    if kind == _BINARY:
        n, at = _read_varint(data, at)
        return bytes(data[at : at + n]), at + n
    if kind == _STRUCT:
        return _read_struct(data, at)
    if kind in (_LIST, _SET):
        head = data[at]
        at += 1
        size, element = head >> 4, head & 0x0F
        if size == 15:
            size, at = _read_varint(data, at)
        items = []
        for _ in range(size):
            if element in (_TRUE, _FALSE):  # in a list a bool is a byte of its own
                item, at = data[at] == _TRUE, at + 1
            else:
                item, at = _read(data, at, element)
            items.append(item)
        return (element, items), at
    if kind in (_TRUE, _FALSE):
        return kind == _TRUE, at
    if kind == _BYTE:
        return data[at], at + 1
    if kind == _DOUBLE:
        return bytes(data[at : at + 8]), at + 8
    raise ValueError(f"unexpected Thrift type {kind} in Parquet metadata")


def _read_struct(data: memoryview, at: int, last: int | None = None) -> tuple[Struct, int]:
    """The struct at ``at`` and where it ends; with ``last``, only as far as that field."""
    fields: Struct = {}
    number = 0
    while True:
        head = data[at]
        at += 1
        if head == 0:
            return fields, at
        if head >> 4:
            number += head >> 4
        else:
            number, at = _read(data, at, _I16)
        value, at = _read(data, at, head & 0x0F)
        fields[number] = (head & 0x0F, value)
        if number == last:
            return fields, at


def _write(kind: int, value: Any) -> bytes:
    if kind in (_I16, _I32, _I64):
        return _zigzag(value)
    if kind == _BINARY:
        return _varint(len(value)) + value
    if kind == _STRUCT:
        return _write_struct(value)
    if kind in (_LIST, _SET):
        element, items = value
        size = len(items)
        head = bytes([size << 4 | element]) if size < 15 else bytes([0xF0 | element]) + _varint(size)
        if element in (_TRUE, _FALSE):
            return head + bytes(_TRUE if item else _FALSE for item in items)
        return head + b"".join([_write(element, item) for item in items])
    if kind in (_TRUE, _FALSE):
        return b""  # the type of the field is the value
    if kind == _BYTE:
        return bytes([value])
    if kind == _DOUBLE:
        return value
    raise ValueError(f"unexpected Thrift type {kind} in Parquet metadata")


def _write_struct(fields: Struct) -> bytes:
    out = []
    previous = 0
    for number in sorted(fields):
        kind, value = fields[number]
        step = number - previous
        out.append(bytes([step << 4 | kind]) if 0 < step < 16 else bytes([kind]) + _zigzag(number))
        out.append(_write(kind, value))
        previous = number
    out.append(b"\0")
    return b"".join(out)


# -- the fields used of the Parquet structs -------------------------------------------------------------------------
_FILE_NUM_ROWS, _FILE_ROW_GROUPS, _FILE_KEY_VALUES = 3, 4, 5
_GROUP_COLUMNS, _GROUP_TOTAL_BYTES, _GROUP_NUM_ROWS, _GROUP_OFFSET, _GROUP_COMPRESSED, _GROUP_ORDINAL = 1, 2, 3, 5, 6, 7
_CHUNK_OFFSET, _CHUNK_META = 2, 3
# ColumnMetaData
_PATH, _CODEC, _NUM_VALUES, _UNCOMPRESSED, _COMPRESSED = 3, 4, 5, 6, 7
_DATA_PAGE, _INDEX_PAGE, _DICTIONARY_PAGE, _STATISTICS, _BLOOM_FILTER, _SIZE_STATISTICS = 9, 10, 11, 12, 14, 16
_OFFSETS = (_DATA_PAGE, _INDEX_PAGE, _DICTIONARY_PAGE, _BLOOM_FILTER)
_LIMITS = (1, 2, 5, 6)  # of Statistics: max and min, in the old and the new order
# Encoding
_RLE, _RLE_DICTIONARY = 3, 8

#: Below this many rows pyarrow encodes all columns: it takes no longer than recognising the constant ones
CONSTANT_MIN_ROWS = 1_000
_MAX_PAGE_VALUES = 2**31 - 1


def _write_buffer(table: pa.Table, **kwargs: Any) -> memoryview:
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, **kwargs)
    return memoryview(sink.getvalue()).cast("B")


def _footer(data: memoryview, last: int | None = None) -> Struct:
    (size,) = struct.unpack("<I", data[-8:-4])
    return _read_struct(data, len(data) - 8 - size, last)[0]


def _row_groups(data: memoryview) -> list[Struct]:
    return _footer(data, _FILE_ROW_GROUPS)[_FILE_ROW_GROUPS][1][1]


@dataclass
class _Chunk:
    """The pages of one column of a row group, and its ColumnMetaData with offsets relative to them."""

    data: bytes | memoryview
    meta: Struct


@dataclass
class _Group:
    rows: int
    chunks: list[_Chunk]


@dataclass
class Encoded:
    """The row groups of a table, ready to append to a file (`GroupWriter.write`)."""

    schema: pa.Schema
    rows: int
    groups: list[_Group]


def _chunk(data: memoryview, column: Struct) -> _Chunk:
    meta: Struct = dict(column[_CHUNK_META][1])
    # (0 is before the first page of any file: some versions write it for "none")
    start = min((meta[f][1] for f in (_DATA_PAGE, _DICTIONARY_PAGE) if f in meta and meta[f][1] > 0), default=0)
    for field in _OFFSETS:
        if field in meta:
            meta[field] = (_I64, max(meta[field][1] - start, 0))
    return _Chunk(data[start : start + meta[_COMPRESSED][1]], meta)


def _width(kind: pa.DataType) -> int:
    """The bytes of a value of the types stored as one run; 0 for the types left to pyarrow."""
    if pa.types.is_integer(kind) or pa.types.is_timestamp(kind) or pa.types.is_date32(kind):
        return kind.bit_width // 8
    return 0


def _constants(table: pa.Table) -> dict[str, tuple[pa.DataType, bytes | str]]:
    """The columns with one value and no nulls: their type (without the dictionary) and that value, as its bytes in Arrow
    or as text."""
    buffers: list[tuple[int, int, int]] = []
    candidates: list[tuple[str, pa.DataType, bytes | str, int]] = []
    for name, column in zip(table.column_names, table.columns):
        kind = column.type
        is_dictionary = pa.types.is_dictionary(kind)
        if is_dictionary and not pa.types.is_string(kind.value_type):
            continue
        width = _width(kind.index_type if is_dictionary else kind)
        if not width or column.null_count:
            continue
        values: set[bytes | str | None] = set()
        ranges = []
        for chunk in column.chunks:
            if len(chunk) == 0:
                continue
            array = chunk.indices if is_dictionary else chunk
            data = array.buffers()[1]
            start, size = array.offset * width, len(array) * width
            view = memoryview(data)
            first = bytes(view[start : start + width])
            if first != bytes(view[start + size - width : start + size]):  # nearly every varying column stops here
                values.clear()
                break
            values.add(chunk.dictionary[int.from_bytes(first, "little")].as_py() if is_dictionary else first)
            ranges.append((data.address + start, size, width))
        value = values.pop() if len(values) == 1 else None
        if value is not None:
            candidates.append((name, kind.value_type if is_dictionary else kind, value, len(ranges)))
            buffers.extend(ranges)
    if not candidates:
        return {}
    repeated = iter(_core._repeatedValues(buffers))
    # (a list: every range of a column is taken from the iterator)
    return {name: (kind, value) for name, kind, value, n in candidates if all([next(repeated) for _ in range(n)])}


def _one_row(kind: pa.DataType, value: bytes | str) -> _Chunk | None:
    """pyarrow's chunk of a column of one row, uncompressed; None if it is not a dictionary page and a data page."""
    if isinstance(value, str):
        array = pa.array([value], kind)
    else:
        array = pa.Array.from_buffers(kind, 1, [None, pa.py_buffer(value)])
    data = _write_buffer(pa.table({"c": array}), compression="none")
    (group,) = _row_groups(data)
    meta: Struct = group[_GROUP_COLUMNS][1][1][0][_CHUNK_META][1]
    dictionary = meta.get(_DICTIONARY_PAGE, (_I64, 0))[1]
    if meta[_CODEC][1] != 0 or not 0 < dictionary < meta[_DATA_PAGE][1]:
        return None
    return _chunk(data, group[_GROUP_COLUMNS][1][1][0])


@functools.lru_cache(maxsize=64)
def _template(kind: pa.DataType) -> tuple[bytes, int, Struct] | None:
    """For a type whose values are the same integers in Parquet: the header of the dictionary page, the bytes of a value
    and the metadata, both of the value 1. None if the value 1 is not where it should be (seconds become milliseconds)."""
    chunk = _one_row(kind, (1).to_bytes(_width(kind), "little"))
    if chunk is None:
        return None
    page = bytes(chunk.data[: chunk.meta[_DATA_PAGE][1]])
    _, start = _read_struct(memoryview(page), 0)
    width = len(page) - start
    one = (1).to_bytes(width, "little") if width in (4, 8) else None
    statistics: Struct = chunk.meta.get(_STATISTICS, (_STRUCT, {}))[1]
    limits = [value for field, (_, value) in statistics.items() if field in _LIMITS]
    if page[start:] != one or any(limit != one for limit in limits):
        return None
    return page[:start], width, chunk.meta


@functools.lru_cache(maxsize=1024)
def _dictionary_of_one(kind: pa.DataType, value: bytes | str) -> tuple[bytes, Struct] | None:
    """The dictionary page of a column with one value, and the metadata of its chunk."""
    template = _template(kind) if isinstance(value, bytes) else None
    if template is not None:
        assert isinstance(value, bytes)
        header, width, meta = template
        signed = not pa.types.is_unsigned_integer(kind)
        stored = int.from_bytes(value, "little", signed=signed).to_bytes(width, "little", signed=signed)
        meta = dict(meta)
        if _STATISTICS in meta:
            statistics: Struct = meta[_STATISTICS][1]
            meta[_STATISTICS] = (
                _STRUCT,
                {field: (t, stored if field in _LIMITS else v) for field, (t, v) in statistics.items()},
            )
        return header + stored, meta
    chunk = _one_row(kind, value)
    return None if chunk is None else (bytes(chunk.data[: chunk.meta[_DATA_PAGE][1]]), chunk.meta)


@functools.lru_cache(maxsize=1024)
def _repeated(kind: pa.DataType, value: bytes | str, nullable: bool, rows: int) -> _Chunk | None:
    """The chunk of a column with ``value`` in ``rows`` rows (its metadata has no path)."""
    one = _dictionary_of_one(kind, value)
    if one is None:
        return None
    dictionary_page, one_meta = one
    run = _varint(rows << 1)  # an RLE run: its length, then the value
    # the levels (1: not null) have a length in front, the dictionary indices a bit width
    levels = struct.pack("<I", len(run) + 1) + run + b"\1" if nullable else b""
    page = levels + b"\1" + run + b"\0"
    header = _write_struct(
        {
            1: (_I32, 0),  # DATA_PAGE
            2: (_I32, len(page)),
            3: (_I32, len(page)),
            5: (_STRUCT, {1: (_I32, rows), 2: (_I32, _RLE_DICTIONARY), 3: (_I32, _RLE), 4: (_I32, _RLE)}),
        }
    )
    pages = dictionary_page + header + page
    meta = dict(one_meta)  # the minimum, the maximum and the null count are those of the one row
    meta.pop(_SIZE_STATISTICS, None)  # (histograms of the levels: optional)
    meta[_DICTIONARY_PAGE] = (_I64, 0)
    meta[_DATA_PAGE] = (_I64, len(dictionary_page))
    meta[_NUM_VALUES] = (_I64, rows)
    meta[_UNCOMPRESSED] = meta[_COMPRESSED] = (_I64, len(pages))
    return _Chunk(pages, meta)


def _by_column(group: Struct) -> dict[str, list[Struct]]:
    """The column chunks of a row group by the name of the table's column (a nested column has several)."""
    columns: dict[str, list[Struct]] = {}
    for column in group[_GROUP_COLUMNS][1][1]:
        columns.setdefault(column[_CHUNK_META][1][_PATH][1][1][0].decode(), []).append(column)
    return columns


#: What identifies the contents of a column while its buffers are alive: its name, its type, whether it is nullable, the
#: row group size, and the offset, the length and the buffer addresses of its chunks
_Key = tuple[Any, ...]
#: The chunks of a column: a list for each row group
_Pages = list[list[_Chunk]]


def _is_flat(kind: pa.DataType) -> bool:
    if pa.types.is_dictionary(kind):
        return _is_flat(kind.value_type)
    return not pa.types.is_nested(kind) and not isinstance(kind, pa.BaseExtensionType)


class ColumnCache:
    """The encoded pages of the columns that tables share, for the calls of `encode` with the same ``kwargs``.

    A column is recognised by the addresses of its buffers. An entry holds the column, so its addresses cannot be used
    by other data while the entry is there (Arrow data is immutable). The first thread to need a column encodes it and
    the others wait for it. The entries used last are kept, up to ``max_bytes`` of pages and columns.
    """

    #: a column that was new this many times and never found again is left out: it differs from table to table
    MAX_MISSES = 32

    def __init__(self, exclude: Collection[str] = (), max_bytes: int = 256 << 20) -> None:
        self._exclude = frozenset(exclude)
        self._max_bytes = max_bytes
        self._lock = threading.Lock()
        self._entries: OrderedDict[_Key, tuple[Future[_Pages], pa.ChunkedArray]] = OrderedDict()
        self._sizes: dict[_Key, int] = {}
        self._bytes = 0
        self._misses: dict[str, int] = {}

    @staticmethod
    def _key(field: pa.Field, column: pa.ChunkedArray, size: int) -> _Key:
        chunks = []
        for chunk in column.chunks:
            buffers = chunk.buffers()
            if isinstance(chunk, pa.DictionaryArray):
                buffers = [*buffers, *chunk.dictionary.buffers()]
                chunks.append((chunk.dictionary.offset, len(chunk.dictionary)))
            chunks.append((chunk.offset, len(chunk), *(None if b is None else b.address for b in buffers)))
        return (field.name, field.type, field.nullable, size, *chunks)

    def claim(self, table: pa.Table, names: Collection[str], size: int) -> tuple[dict[str, Future[_Pages]], dict[str, _Key]]:
        """Of the columns ``names``: the pages that are known or that another thread is encoding, and the keys of those
        the caller has to encode and `put` (or `drop`)."""
        keys: dict[str, _Key] = {}
        for name in names:
            field = table.schema.field(name)
            if name not in self._exclude and self._misses.get(name, 0) < self.MAX_MISSES and _is_flat(field.type):
                keys[name] = self._key(field, table.column(name), size)
        known: dict[str, Future[_Pages]] = {}
        mine: dict[str, _Key] = {}
        with self._lock:
            for name, key in keys.items():
                entry = self._entries.get(key)
                if entry is None:
                    self._entries[key] = (Future(), table.column(name))
                    self._misses[name] = self._misses.get(name, 0) + 1
                    mine[name] = key
                else:
                    self._entries.move_to_end(key)
                    self._misses[name] = -(2**62)  # it is shared: never left out
                    known[name] = entry[0]
        return known, mine

    def put(self, key: _Key, pages: _Pages) -> None:
        with self._lock:
            future, column = self._entries[key]
            self._sizes[key] = column.nbytes + sum(len(chunk.data) for group in pages for chunk in group)
            self._bytes += self._sizes[key]
            for old in list(self._entries) if self._bytes > self._max_bytes else ():
                if self._bytes <= self._max_bytes:
                    break
                if old in self._sizes:  # (the others are being encoded)
                    self._bytes -= self._sizes.pop(old)
                    del self._entries[old]
        future.set_result(pages)

    def drop(self, key: _Key, error: BaseException) -> None:
        """The caller could not encode the column: the threads that wait for it encode it themselves."""
        with self._lock:
            future, _ = self._entries.pop(key)
        future.set_exception(error)


def _encode_columns(table: pa.Table, size: int, kwargs: dict[str, Any]) -> tuple[list[int], dict[str, _Pages]]:
    """pyarrow's row groups of ``table``: their rows, and the chunks of each column."""
    data = _write_buffer(table.replace_schema_metadata(None), row_group_size=size, store_schema=False, **kwargs)
    rows: list[int] = []
    pages: dict[str, _Pages] = {name: [] for name in table.column_names}
    for group in _row_groups(data):
        rows.append(group[_GROUP_NUM_ROWS][1])
        for name, columns in _by_column(group).items():
            pages[name].append([_chunk(data, column) for column in columns])
    return rows, pages


def encode(
    table: pa.Table, row_group_size: int | None = None, cache: ColumnCache | None = None, **kwargs: Any
) -> Encoded:
    """``table`` as row groups of at most ``row_group_size`` rows (default: one); ``kwargs``: of ``ParquetWriter``.
    ``cache``: takes the pages of the columns this table shares with earlier ones from there."""
    size = row_group_size or max(table.num_rows, 1)
    schema = table.schema
    constants: dict[str, tuple[pa.DataType, bytes | str]] = {}
    if min(size, table.num_rows) >= CONSTANT_MIN_ROWS and size <= _MAX_PAGE_VALUES:
        constants = {name: one for name, one in _constants(table).items() if _dictionary_of_one(*one) is not None}
        if len(constants) == table.num_columns:
            constants.popitem()  # the row groups are those of the columns pyarrow writes
    names = [name for name in schema.names if name not in constants]
    known: dict[str, Future[_Pages]] = {}
    mine: dict[str, _Key] = {}
    if cache is not None and table.num_rows:
        known, mine = cache.claim(table, names, size)
    pages: dict[str, _Pages] = {}
    try:
        # (all of them known: any column, for the row groups)
        rows, pages = _encode_columns(table.select([name for name in names if name not in known] or names[:1]), size, kwargs)
        for name in list(mine):
            assert cache is not None
            # copies: a view would keep the pages of the whole table
            kept = [[_Chunk(bytes(chunk.data), chunk.meta) for chunk in group] for group in pages[name]]
            pages[name] = kept
            cache.put(mine[name], kept)
            del mine[name]
    except BaseException as error:
        for key in mine.values():
            assert cache is not None
            cache.drop(key, error)
        raise
    # after this thread's own columns are there for the others: two threads never wait for each other
    failed = []
    for name, future in known.items():
        if future.exception() is None:
            pages[name] = future.result()
        else:
            failed.append(name)
    if failed:
        pages.update(_encode_columns(table.select(failed), size, kwargs)[1])
    groups = []
    for i, n in enumerate(rows):
        chunks = []
        for name in schema.names:
            if name in constants:
                chunk = _repeated(*constants[name], schema.field(name).nullable, n)
                assert chunk is not None
                path = (_LIST, (_BINARY, [name.encode()]))
                chunks.append(_Chunk(chunk.data, {**chunk.meta, _PATH: path}))
            else:
                chunks.extend(pages[name][i])
        groups.append(_Group(n, chunks))
    return Encoded(schema, table.num_rows, groups)


class GroupWriter:
    """A Parquet file made of the row groups of `encode`. Not thread safe: one thread at a time appends."""

    def __init__(self, path: str | os.PathLike[str], schema: pa.Schema, **kwargs: Any) -> None:
        self.schema = schema
        # the schema, the version and the key-value metadata of the footer are those pyarrow writes for an empty table
        self._footer = _footer(_write_buffer(schema.empty_table(), **kwargs))
        self._groups: list[Struct] = []
        self._rows = 0
        self._at = 4
        self._file = open(path, "wb")
        self._file.write(b"PAR1")

    def write(self, encoded: Encoded) -> None:
        if not encoded.schema.equals(self.schema, check_metadata=False):
            raise ValueError(
                f"Table schema does not match schema used to create file: \ntable:\n{encoded.schema!s} vs. \n"
                f"file:\n{self.schema!s}"
            )
        for group in encoded.groups:
            start = self._at
            columns: list[Struct] = []
            uncompressed = 0
            for chunk in group.chunks:
                meta = dict(chunk.meta)
                for field in _OFFSETS:
                    if field in meta:
                        meta[field] = (_I64, meta[field][1] + self._at)
                self._file.write(chunk.data)
                self._at += len(chunk.data)
                uncompressed += meta[_UNCOMPRESSED][1]
                columns.append({_CHUNK_OFFSET: (_I64, 0), _CHUNK_META: (_STRUCT, meta)})
            entry: Struct = {
                _GROUP_COLUMNS: (_LIST, (_STRUCT, columns)),
                _GROUP_TOTAL_BYTES: (_I64, uncompressed),
                _GROUP_NUM_ROWS: (_I64, group.rows),
                _GROUP_OFFSET: (_I64, start),
                _GROUP_COMPRESSED: (_I64, self._at - start),
            }
            if len(self._groups) < 2**15:
                entry[_GROUP_ORDINAL] = (_I16, len(self._groups))
            self._groups.append(entry)
            self._rows += group.rows

    def add_key_value_metadata(self, values: dict[bytes, bytes]) -> None:
        entries: list[Struct] = [{1: (_BINARY, key), 2: (_BINARY, value)} for key, value in values.items()]
        existing = self._footer.get(_FILE_KEY_VALUES, (_LIST, (_STRUCT, [])))[1][1]
        self._footer[_FILE_KEY_VALUES] = (_LIST, (_STRUCT, existing + entries))

    def close(self) -> None:
        if self._file.closed:
            return
        try:
            self._footer[_FILE_NUM_ROWS] = (_I64, self._rows)
            self._footer[_FILE_ROW_GROUPS] = (_LIST, (_STRUCT, self._groups))
            footer = _write_struct(self._footer)
            self._file.write(footer + struct.pack("<I", len(footer)) + b"PAR1")
        finally:
            self._file.close()
