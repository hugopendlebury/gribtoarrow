"""Windows (de-accumulation, time means, extremes) of a Parquet dataset written by ``to_parquet``.

The fields are found from the Parquet metadata: ``to_parquet`` writes every message as its own row group(s), so the
statistics of the identity columns (``shortName``, ``step``, ``startStep``, ``datetime`` ...) give each field without
reading any data (min = max in a row group of one message). A row group whose statistics don't (several messages in
one row group, or no statistics) has only its identity columns read. Each output window then reads the row groups of
its fields, each kept only until its last use in the plan.

Both layouts work: ``long`` (the ``to_table`` columns) and ``normalized`` (the ``values/`` table, whose rows have
``grid_id`` and ``point`` in place of the coordinates; join the result with ``grid/`` for them).
"""

from __future__ import annotations

import collections
import os
import urllib.parse
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from . import _windows
from ._reader import _ID_FIELDS
from ._windows import _TABLE_KEYS, ClipNegative, _Field


def parquet_files(source: Any) -> list[str] | None:
    """The Parquet files of ``source``: a Parquet file, or a directory of them as ``to_parquet`` writes (with
    ``layout="normalized"``, those of its ``values/`` table). None if ``source`` is not one."""
    if not isinstance(source, (str, os.PathLike)):
        return None
    path = os.fspath(source)
    if os.path.isfile(path):
        with open(path, "rb") as f:
            return [path] if f.read(4) == b"PAR1" else None
    if not os.path.isdir(path):
        return None
    values = os.path.join(path, "values")
    if os.path.isdir(values) and os.path.isdir(os.path.join(path, "grid")):
        path = values
    files = []
    for root, dirs, names in os.walk(path):
        dirs[:] = sorted(d for d in dirs if not d.startswith((".", "_")))  # hidden / temporary directories
        files.extend(os.path.join(root, n) for n in sorted(names) if n.endswith(".parquet") and not n.startswith((".", "_")))
    return files or None


@dataclass(frozen=True)
class _Locator:
    """Where a field's rows are: ``count`` rows from ``offset`` of row groups ``row_groups`` of ``path``, read
    together."""

    path: str
    row_groups: tuple[int, ...]
    offset: int
    count: int


@dataclass
class _Segment:
    path: str
    row_group: int
    group_rows: int
    offset: int
    count: int
    identity: dict[str, Any]


def _path_keys(path: str, names: list[str]) -> dict[str, Any]:
    """The identity keys a file lacks that its directory names (``key=value``, as ``to_parquet(partition_by=...)``
    writes them) give: the same value in every row of the file."""
    found: dict[str, Any] = {}
    for part in os.path.dirname(path).split(os.sep):
        key, equal, value = part.partition("=")
        if equal and key in _TABLE_KEYS and key not in names:
            value = urllib.parse.unquote(value)
            try:
                found[key] = int(value)
            except ValueError:
                found[key] = value
    return found


def _segments(path: str, parquet: pq.ParquetFile) -> list[_Segment]:
    """The runs of rows with the same identity in each row group of a file, from the statistics when they settle it."""
    metadata = parquet.metadata
    names = metadata.schema.to_arrow_schema().names
    from_path = _path_keys(path, names)
    _windows._check_table_columns([*names, *from_path])
    keys = [k for k in _TABLE_KEYS if k in names]
    column = {metadata.row_group(0).column(j).path_in_schema: j for j in range(metadata.num_columns)} if metadata.num_row_groups else {}
    segments: list[_Segment] = []
    for i in range(metadata.num_row_groups):
        group = metadata.row_group(i)
        n = group.num_rows
        if n == 0:
            continue
        identity = _identity_from_statistics(group, column, keys, n)
        if identity is not None:
            segments.append(_Segment(path, i, n, 0, n, {**identity, **from_path}))
            continue
        table = parquet.read_row_group(i, columns=keys)
        for start, count, first in _runs(table, keys):
            segments.append(_Segment(path, i, n, start, count, {**first, **from_path}))
    return segments


def _identity_from_statistics(group: Any, column: dict[str, int], keys: list[str], rows: int) -> dict[str, Any] | None:
    """The identity of a row group when its statistics show one value (or only nulls) per key column, else None.

    Arrow writes row group min / max untruncated (a value over its statistics size gets no statistics: then the
    columns are read), so min == max is the value."""
    identity: dict[str, Any] = {}
    for key in keys:
        j = column.get(key)
        statistics = group.column(j).statistics if j is not None else None
        if statistics is None:
            return None
        if statistics.null_count == rows:
            identity[key] = None
            continue
        if not statistics.has_min_max or statistics.null_count or statistics.min != statistics.max:
            return None
        identity[key] = statistics.min
    return identity


def _runs(table: pa.Table, keys: list[str]) -> list[tuple[int, int, dict[str, Any]]]:
    """(first row, rows, identity) of the runs of rows of ``table`` with the same values in ``keys``."""
    n = table.num_rows
    change = None
    pc = _windows.pc
    for key in keys:
        values = table[key].combine_chunks()
        if pa.types.is_dictionary(values.type):
            values = values.dictionary_decode()
        a, b = values.slice(1), values.slice(0, n - 1)
        differs = pc.or_(pc.fill_null(pc.not_equal(a, b), False), pc.not_equal(pc.is_null(a), pc.is_null(b)))
        change = differs if change is None else pc.or_(change, differs)
    boundaries = pc.indices_nonzero(change).to_pylist() if change is not None else []
    starts = [0, *(i + 1 for i in boundaries)]
    counts = [b - a for a, b in zip(starts, [*starts[1:], n])]
    firsts = table.take(pa.array(starts, pa.int64())).to_pylist()
    return list(zip(starts, counts, firsts))


def _merged(segments: list[_Segment]) -> list[tuple[_Locator, dict[str, Any]]]:
    """The fields: consecutive segments of a file with the same identity are one field (a message written as several
    row groups with ``row_group_size``)."""
    merged: list[tuple[list[_Segment], int]] = []  # the segments of a field, and its row count
    for segment in segments:
        if merged:
            parts, count = merged[-1]
            last = parts[-1]
            if (
                segment.path == last.path
                and segment.identity == last.identity
                and last.offset + last.count == last.group_rows  # the field reaches the end of its row group
                and segment.offset == 0
                and segment.row_group == last.row_group + 1
            ):
                parts.append(segment)
                merged[-1] = (parts, count + segment.count)
                continue
        merged.append(([segment], segment.count))
    return [
        (_Locator(parts[0].path, tuple(p.row_group for p in parts), parts[0].offset, count), parts[0].identity)
        for parts, count in merged
    ]


def _scan(files: list[str], roles: _windows.Roles) -> list[_Field]:
    fields: list[_Field] = []
    for path in files:
        parquet = pq.ParquetFile(path)
        try:
            segments = _segments(path, parquet)
        finally:
            parquet.close()
        for locator, identity in _merged(segments):
            field = _windows._table_field(identity, locator.count, locator, roles)
            if field is not None:
                fields.append(field)
    return fields


class _Reader:
    """Reads the rows of fields in plan order, keeping each field only until its last use in the plan.

    A term that isn't the output's template needs only its values and coordinates, so only those columns are read
    (a field's identity columns, the same in every row, cost as much as its values at 0.1 degrees)."""

    def __init__(self, outputs: list[_windows._Output]) -> None:
        self.files: dict[str, pq.ParquetFile] = {}
        self.cache: dict[_Locator, tuple[pa.Table, bool]] = {}  # the rows, and whether all columns were read
        self.uses: collections.Counter[_Locator] = collections.Counter()
        self.template_uses: collections.Counter[_Locator] = collections.Counter()
        for output in outputs:
            for locator in {f.locator for f, _ in output.terms} | {output.template.locator if output.template else None}:
                if locator is not None:
                    self.uses[locator] += 1
            if output.template is not None:
                self.template_uses[output.template.locator] += 1
        self.reads = 0
        self.peak = 0  # the most fields held at once

    def __call__(self, field: _Field, whole: bool) -> pa.Table:
        locator: _Locator = field.locator
        cached = self.cache.get(locator)
        if cached is not None and (cached[1] or not whole):
            return cached[0]
        parquet = self.files.get(locator.path)
        if parquet is None:
            parquet = self.files[locator.path] = pq.ParquetFile(locator.path)
        columns = None if whole else _term_columns(parquet.schema_arrow.names)
        table = parquet.read_row_groups(list(locator.row_groups), columns=columns).slice(locator.offset, locator.count)
        if columns is None:  # the keys of the directory names, in the types of to_table
            for name, value in _path_keys(locator.path, table.column_names).items():
                column = pa.array([value] * table.num_rows)
                table = table.append_column(name, column.cast(_ID_FIELDS[name]) if name in _ID_FIELDS else column)
        self.reads += 1
        self.cache[locator] = (table, whole)
        self.peak = max(self.peak, len(self.cache))
        return table

    def done(self, output: _windows._Output) -> None:
        """Forget the fields ``output`` was the last use of."""
        if output.template is not None:
            self.template_uses[output.template.locator] -= 1
        for locator in {f.locator for f, _ in output.terms} | {output.template.locator if output.template else None}:
            if locator is None:
                continue
            self.uses[locator] -= 1
            if self.uses[locator] <= 0:
                self.cache.pop(locator, None)
            elif locator in self.cache and self.cache[locator][1] and not self.template_uses[locator]:
                table = self.cache[locator][0]  # its later uses are as a term: keep values and coordinates only
                self.cache[locator] = (table.select(_term_columns(table.column_names)), False)

    def close(self) -> None:
        for parquet in self.files.values():
            parquet.close()
        self.files.clear()
        self.cache.clear()


def _term_columns(names: list[str]) -> list[str]:
    return [c for c in names if c in _windows._COORDINATE_COLUMNS or c in _windows._VALUE_COLUMNS]


def parquet_windows(files: list[str], derivation: Any) -> pa.Table:
    """The windows of the fields of ``files`` (a ``to_parquet`` dataset), read one field at a time."""
    return _windows._concat(list(parquet_window_tables(files, derivation)))


def parquet_window_tables(files: list[str], derivation: Any) -> Iterator[pa.Table]:
    """The table of each window, in plan order: the fields are read when needed and forgotten after their last use.
    Gaps and other planning errors raise before the first table."""
    roles = _windows.source_roles(derivation, "a Parquet dataset")
    fields = _scan(files, roles)
    if not fields:
        raise ValueError(f"no field of {_windows._listed(roles)} found in the Parquet dataset")
    outputs = _windows._plan(fields, derivation.interval, derivation.cumulative, derivation.on_gap, derivation.midrange, derivation.degree)
    return _tables(outputs, _Reader(outputs), derivation.rate, derivation.clip_negative)


def _tables(outputs: list[_windows._Output], read: _Reader, rate: bool, clip_negative: ClipNegative) -> Iterator[pa.Table]:
    try:
        for output, table in zip(outputs, _windows._output_tables(outputs, read, rate, clip_negative)):
            read.done(output)
            yield table
    finally:
        read.close()
