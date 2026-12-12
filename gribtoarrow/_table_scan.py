"""The scanning half of `TableReader`: ``where`` conditions as ``pyarrow.dataset`` filter expressions, and the scans which
read the identity columns of a table only (the distinct fields, the runs of rows of each field) or hand the rows out in
batches.

A filter expression is an optimisation, never a selection: ``where`` keeps the per-field test (`_reader._predicate`), so
an expression only has to be *no narrower* than it (it may read rows of fields which the test then drops). Every
function here answers "no expression" (None) rather than guess when it can not be sure of that.

This module must not import ``_table``.
"""

from __future__ import annotations

import datetime
import numbers
from collections import deque
from collections.abc import Iterable, Iterator, Sequence
from typing import Any

import pyarrow as pa
import pyarrow.compute as _pc
import pyarrow.dataset as _pads

from ._reader import _comparable

pc: Any = _pc

__all__ = [
    "Rows",
    "condition",
    "distinct_keys",
    "plain_array",
    "point_filter",
    "run_keys",
]

#: a candidate which no value of the column can equal (it contributes nothing to the expression)
_NO_MATCH = object()
#: a candidate whose comparison the expression can not reproduce exactly (no expression at all)
_UNSUPPORTED = object()

#: an ``isin`` of this many values or fewer is written as an OR of equalities for the types which need it
_MAX_ALTERNATIVES = 256


def plain_array(array: pa.Array | pa.ChunkedArray) -> Any:
    """A dictionary array as its values (a field's identity is compared by value, whatever the encoding)."""
    if pa.types.is_dictionary(array.type):
        return array.cast(array.type.value_type)
    return array


def _kind(kind_of: pa.DataType) -> str | None:
    """The comparison class of a column type: ``int``, ``float``, ``str``, ``time`` (naive, to the microsecond), or None
    (a type no expression is written for)."""
    if pa.types.is_dictionary(kind_of):
        kind_of = kind_of.value_type
    if pa.types.is_integer(kind_of):
        return "int"
    if pa.types.is_floating(kind_of):
        return "float"
    if pa.types.is_string(kind_of) or pa.types.is_large_string(kind_of):
        return "str"
    if pa.types.is_timestamp(kind_of) and kind_of.tz is None and kind_of.unit in ("s", "ms", "us"):
        return "time"
    return None


def _value_type(kind_of: pa.DataType) -> pa.DataType:
    return kind_of.value_type if pa.types.is_dictionary(kind_of) else kind_of


def _int_range(kind_of: pa.DataType) -> tuple[int, int]:
    bits = kind_of.bit_width
    if pa.types.is_signed_integer(kind_of):
        return -(1 << (bits - 1)), (1 << (bits - 1)) - 1
    return 0, (1 << bits) - 1


#: the kind of column each property of a field (`where(level=...)`) is compared as: the field converts the column's
#: value (``float(level)``, ``int(step)``, ``str(variable)``), so the column must be of the kind the conversion is exact for
_SELECTOR_KINDS = {
    "variable": ("str",),
    "level_type": ("str",),
    "level": ("int", "float"),
    "step": ("int",),
    "start_step": ("int",),
    "member": ("int",),
    "valid_time": ("time",),
    "reference_time": ("time",),
}


def _typed(kind: str, column: pa.DataType, value: Any, raw: bool) -> Any:
    """``value`` as the python value an equality on a column of ``kind`` compares with, `_NO_MATCH` if the column can not
    hold it, `_UNSUPPORTED` if the expression can not stand for ``value == column value`` (and, for a raw key, the
    ``str(a) == str(b)`` fallback of `_predicate`)."""
    if isinstance(value, bool):
        return _UNSUPPORTED
    if kind == "int":
        low, high = _int_range(_value_type(column))
        if isinstance(value, numbers.Integral):
            found = int(value)
        elif isinstance(value, numbers.Real):
            number = float(value)
            if number != number or number in (float("inf"), float("-inf")) or not number.is_integer():
                return _NO_MATCH
            found = int(number)
        elif raw and isinstance(value, str):
            try:
                found = int(value)
            except ValueError:
                return _NO_MATCH
        else:
            return _UNSUPPORTED
        return found if low <= found <= high else _NO_MATCH
    if kind == "float":
        if isinstance(value, numbers.Real):
            try:
                return float(value)
            except OverflowError:
                return _UNSUPPORTED
        return _UNSUPPORTED
    if kind == "str":
        if isinstance(value, str):
            return value
        if raw and isinstance(value, numbers.Real):
            return str(value)
        return _UNSUPPORTED
    if kind == "time":
        return value if isinstance(value, datetime.datetime) else _UNSUPPORTED
    return _UNSUPPORTED


def _bound(kind: str, value: Any) -> Any:
    """A bound of a slice: only a value which python compares with the column's without an error."""
    if isinstance(value, bool):
        return _UNSUPPORTED
    if kind in ("int", "float") and isinstance(value, numbers.Real):
        try:
            pa.scalar(value)
        except (OverflowError, pa.ArrowException, TypeError):
            return _UNSUPPORTED
        return value
    if kind == "str" and isinstance(value, str):
        return value
    if kind == "time" and isinstance(value, datetime.datetime):
        return value
    return _UNSUPPORTED


def _scalar(kind: str, value: Any) -> pa.Scalar:
    return pa.scalar(value, pa.timestamp("us")) if kind == "time" else pa.scalar(value)


def _any(expressions: list[Any]) -> Any:
    """The OR of ``expressions``, as a balanced tree (a long chain is deep to evaluate)."""
    while len(expressions) > 1:
        expressions = [
            expressions[i] | expressions[i + 1] if i + 1 < len(expressions) else expressions[i]
            for i in range(0, len(expressions), 2)
        ]
    return expressions[0]


def _never(name: str) -> Any:
    field = _pads.field(name)
    return field.is_null() & field.is_valid()


def condition(
    column: str, column_type: pa.DataType, role: str | None, name: str, wanted: Any, raw: bool
) -> Any | None:
    """The filter expression (no narrower than `_reader._predicate`) of the condition ``where(name=wanted)`` on a column
    which holds the same value for every row of a field, or None. ``role`` is the property of the field the name selects
    (None: a raw key), ``raw`` whether the test is the one of a raw key (which also matches the text of a number)."""
    kind = _kind(column_type)
    if kind is None:
        return None
    if role is not None and kind not in _SELECTOR_KINDS.get(role, ()):
        return None
    field = _pads.field(column)
    if isinstance(wanted, slice):
        if wanted.step is not None or role == "variable":
            return None  # (a variable which is null reads as "" in a slice: not a null the expression drops)
        low, high = _comparable(wanted.start), _comparable(wanted.stop)
        parts: list[Any] = [field.is_valid()]
        for value, operator in ((low, "ge"), (high, "lt")):
            if value is None:
                continue
            checked = _bound(kind, value)
            if checked is _UNSUPPORTED:
                return None
            parts.append(field >= _scalar(kind, checked) if operator == "ge" else field < _scalar(kind, checked))
        combined = parts[0]
        for part in parts[1:]:
            combined = combined & part
        return combined
    if isinstance(wanted, (list, tuple, set, frozenset)):
        candidates = [_comparable(c) for c in wanted]
    else:
        candidates = [_comparable(wanted)]
    values: list[Any] = []
    alternatives: list[Any] = []
    for candidate in candidates:
        if candidate is None:
            alternatives.append(field.is_null())
            continue
        if role == "variable" and candidate == "":
            alternatives.append(field.is_null())  # a null variable reads as "": it matches ""
        typed = _typed(kind, column_type, candidate, raw)
        if typed is _UNSUPPORTED:
            return None
        if typed is not _NO_MATCH:
            values.append(typed)
    values = list(dict.fromkeys(values))
    if len(values) == 1 or kind in ("time", "float"):
        if len(values) > _MAX_ALTERNATIVES:
            return None
        alternatives.extend(field == _scalar(kind, v) for v in values)
    elif values:
        alternatives.append(field.isin(pa.array(values, type=pa.string() if kind == "str" else _value_type(column_type))))
    return _any(alternatives) if alternatives else _never(column)


def point_filter(clauses: Sequence[tuple[int, Sequence[int] | pa.Array | None]]) -> Any:
    """``(grid_id == g) & point.isin(points)``, OR'ed over the grids (``points`` None: the whole grid)."""
    alternatives = []
    grid_id, point = _pads.field("grid_id"), _pads.field("point")
    for grid, points in clauses:
        clause = grid_id == pa.scalar(grid, pa.int64())
        if points is not None:
            clause = clause & point.isin(points if isinstance(points, pa.Array) else pa.array(points, pa.int64()))
        alternatives.append(clause)
    return _any(alternatives) if alternatives else _never("grid_id")


# ---------------------------------------------------------------------------------------------------------------------
# identity scans
# ---------------------------------------------------------------------------------------------------------------------


def _key_columns(batch: pa.RecordBatch | pa.Table, columns: Sequence[str]) -> list[Any]:
    """The key columns of a batch as arrays of values (a dictionary decoded, a timestamp at the microsecond: what a field
    holds as its identity)."""
    arrays = []
    for name in columns:
        array = batch.column(name)
        array = plain_array(array)
        if pa.types.is_timestamp(array.type):
            array = array.cast(pa.timestamp("us"))
        arrays.append(array)
    return arrays


def _changes(arrays: list[Any], n: int) -> list[int]:
    """The rows (1 .. n-1) whose key differs from the row before."""
    changed = None
    for array in arrays:
        after, before = array.slice(1), array.slice(0, n - 1)
        different = pc.fill_null(pc.not_equal(after, before), False)
        different = pc.or_(different, pc.xor(pc.is_null(after), pc.is_null(before)))
        if pa.types.is_floating(array.type):  # NaN is one value
            both = pc.fill_null(pc.and_(pc.is_nan(after), pc.is_nan(before)), False)
            different = pc.and_(different, pc.invert(both))
        changed = different if changed is None else pc.or_(changed, different)
    assert changed is not None
    return [i + 1 for i in pc.indices_nonzero(changed).to_pylist()]


def run_keys(batch: pa.RecordBatch | pa.Table, columns: Sequence[str]) -> list[tuple[tuple[Any, ...], int]]:
    """The runs of equal keys of a batch, in order: ``(key, rows)``."""
    n = batch.num_rows
    if n == 0:
        return []
    if not columns:
        return [((), n)]
    arrays = _key_columns(batch, columns)
    starts = [0, *_changes(arrays, n)] if n > 1 else [0]
    indexes = pa.array(starts, pa.int64())
    keys = list(zip(*(a.take(indexes).to_pylist() for a in arrays)))
    ends = [*starts[1:], n]
    return [(key, end - start) for key, start, end in zip(keys, starts, ends)]


def merge_runs(
    runs: list[list[Any]], finished: set[tuple[Any, ...]], batch_runs: Iterable[tuple[tuple[Any, ...], int]]
) -> bool:
    """Adds the runs of one batch to ``runs`` (``[key, rows]``, merging the one which continues). False if a key comes
    back after another one: the rows of a field are not contiguous."""
    for key, count in batch_runs:
        if runs and runs[-1][0] == key:
            runs[-1][1] += count
            continue
        if runs:
            finished.add(runs[-1][0])
        if key in finished:
            return False
        runs.append([key, count])
    return True


def distinct_keys(batches: Iterable[pa.RecordBatch], columns: Sequence[str]) -> list[tuple[Any, ...]]:
    """The distinct keys of the rows, in order of first appearance (``[()]`` for no column and some rows)."""
    seen: dict[tuple[Any, ...], None] = {}
    for batch in batches:
        n = batch.num_rows
        if n == 0:
            continue
        if not columns:
            seen[()] = None
            continue
        arrays = _key_columns(batch, columns)
        names = [f"k{i}" for i in range(len(arrays))]
        table = pa.Table.from_arrays([*arrays, pa.array(range(n), pa.int64())], names=[*names, "row"])
        groups = table.group_by(names, use_threads=False).aggregate([("row", "min")])
        order = pc.sort_indices(groups.column("row_min"))
        groups = groups.take(order)
        for key in zip(*(groups.column(name).to_pylist() for name in names)):
            seen.setdefault(key, None)
    return list(seen)


class Rows:
    """Rows handed out in exact counts from a stream of batches (``feed``) or batches pushed by the caller."""

    def __init__(self, batches: Iterator[pa.RecordBatch] | None = None) -> None:
        self._batches = batches
        self._pending: deque[pa.RecordBatch] = deque()
        self.rows = 0

    def push(self, batch: pa.RecordBatch) -> None:
        if batch.num_rows:
            self._pending.append(batch)
            self.rows += batch.num_rows

    def take(self, n: int) -> pa.Table:
        """The next ``n`` rows as one table (``ValueError`` if the stream has fewer)."""
        parts: list[pa.RecordBatch] = []
        need = n
        while need > 0:
            if not self._pending:
                batch = None if self._batches is None else next(self._batches, None)
                if batch is None:
                    raise ValueError("the source gave fewer rows than the first pass counted: it changed while it was read")
                self.push(batch)
                continue
            first = self._pending[0]
            if first.num_rows <= need:
                parts.append(first)
                self._pending.popleft()
                need -= first.num_rows
            else:
                parts.append(first.slice(0, need))
                self._pending[0] = first.slice(need)
                need = 0
        self.rows -= n
        return pa.Table.from_batches(parts).combine_chunks()
