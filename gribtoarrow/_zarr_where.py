"""
Pushing the conditions of `ZarrReader.where` down to the coordinates.

A ``where`` condition on ``variable``, ``valid_time``, ``reference_time``, ``step``, ``level``, ``level_type`` or
``member`` is a test of one property of a field. Every one of these properties is a function of the *indexes* of the
field along its non-spatial dimensions, so instead of building a `ZarrField` for each of the (possibly 10^7 or more)
fields and testing it, the test is run once over the coordinate (vectorised with pyarrow, or by binary search when the
coordinate is sorted) and the enumeration only walks the indexes which pass.

`push` computes, for one variable, either a verdict for the whole variable (``True`` / ``False``), or a list of
`Constraint` objects (a range and / or a boolean mask over the flat index of one or more adjacent dimensions), or None
when the condition cannot be pushed down for that variable (the reader then keeps the per field predicate for it).
The semantics are exactly those of `gribtoarrow._reader._predicate`.
"""

from __future__ import annotations

import bisect
import datetime
import math
import numbers
import types
from collections.abc import Callable, Sequence
from typing import Any

import pyarrow as pa
import pyarrow.compute as _pc

from ._reader import _comparable, _predicate

#: pyarrow.compute functions are generated at import time, which the type checkers can not see
pc: Any = _pc

#: the `where` names which are properties of a field that can be computed from the coordinates
PUSHABLE = frozenset({"variable", "level", "level_type", "step", "member", "valid_time", "reference_time"})


class Unsupported(Exception):
    """The condition cannot be evaluated over a coordinate (the per field predicate is used instead)."""


class Constraint:
    """
    The indexes of the adjacent dimensions ``positions`` (positions in the dimensions of the array, ascending) which
    pass: ``lo <= flat < hi`` and, when there is a ``mask``, ``mask[flat]``. ``flat`` is the C order index over the
    dimensions in ``positions``.
    """

    __slots__ = ("hi", "lo", "mask", "positions")

    def __init__(self, positions: tuple[int, ...], lo: int, hi: int, mask: pa.Array | None) -> None:
        self.positions = positions
        self.lo = lo
        self.hi = hi
        self.mask = mask


def _arange(n: int) -> pa.Array:
    if n <= 0:
        return pa.array([], pa.int64())
    return pc.subtract(pc.cumulative_sum(pa.repeat(pa.scalar(1, pa.int64()), n)), 1)


# ---------------------------------------------------------------------------------------------------------------------
# sorted coordinates
# ---------------------------------------------------------------------------------------------------------------------


class SortedViews:
    """Per reader cache: the coordinates (int64 / float64 / timestamp) that are sorted and null free, as sequences."""

    def __init__(self) -> None:
        self._views: dict[int, tuple[pa.Array, Any]] = {}

    def view(self, values: pa.Array) -> Any:
        """A random access sequence of the values (comparable with Python numbers), or None if not usable."""
        hit = self._views.get(id(values))
        if hit is not None:
            return hit[1]
        view = None
        n = len(values)
        t = values.type
        code = "q" if pa.types.is_int64(t) or (pa.types.is_timestamp(t) and t.unit == "us") else "d" if pa.types.is_float64(t) else None
        if code is not None and values.null_count == 0 and values.offset == 0 and n > 0:
            if n == 1 or pc.all(pc.greater_equal(values.slice(1), values.slice(0, n - 1))).as_py():
                raw = values.cast(pa.int64()) if code == "q" and not pa.types.is_int64(t) else values
                view = memoryview(raw.buffers()[1]).cast("B").cast(code)[:n]
                self._views[id(values)] = (values, view)  # keeps the buffer alive
                return view
        self._views[id(values)] = (values, None)
        return view


# ---------------------------------------------------------------------------------------------------------------------
# the condition over a coordinate
# ---------------------------------------------------------------------------------------------------------------------

_IGNORED = (str, bytes, datetime.date)  # never equal to a number (or, for date, to a datetime)


def _time_scalar(x: Any) -> int:
    if not isinstance(x, datetime.datetime):
        raise Unsupported
    return pa.scalar(x, pa.timestamp("us")).value


def _num_scalar(x: Any) -> float:
    if isinstance(x, bool):
        return float(x)
    if not isinstance(x, numbers.Real):
        raise Unsupported
    return float(x)


def _evaluate(values: Callable[[], pa.Array], size: int, raw: pa.Array | None, kind: str, wanted: Any, views: SortedViews) -> tuple[int, int, pa.Array | None]:
    """``(lo, hi, mask)`` of the indexes of a coordinate (length ``size``) passing the condition ``wanted``."""
    view = views.view(raw) if raw is not None else None
    time = kind == "time"
    scalar = _time_scalar if time else _num_scalar

    def array(items: list[Any]) -> pa.Array:
        return pa.array(items, pa.timestamp("us") if time else pa.float64())

    if isinstance(wanted, slice):
        start, stop = _comparable(wanted.start), _comparable(wanted.stop)
        a = None if start is None else scalar(start)
        b = None if stop is None else scalar(stop)
        if view is not None and not any(isinstance(x, float) and math.isnan(x) for x in (a, b)):
            lo = 0 if a is None else bisect.bisect_left(view, a)
            hi = size if b is None else bisect.bisect_left(view, b)
            return lo, max(lo, hi), None
        data = values()
        mask = pa.repeat(pa.scalar(True), size)
        if a is not None:
            mask = pc.and_(mask, pc.greater_equal(data, pa.scalar(a, pa.int64()).cast(data.type) if time else pa.scalar(a, pa.float64())))
        if b is not None:
            mask = pc.and_(mask, pc.less(data, pa.scalar(b, pa.int64()).cast(data.type) if time else pa.scalar(b, pa.float64())))
        return 0, size, pc.fill_null(mask, False)

    is_list = isinstance(wanted, (list, tuple, set, frozenset))
    candidates = [_comparable(c) for c in (wanted if is_list else [wanted])]
    has_none = any(c is None for c in candidates)
    items: list[Any] = []
    for c in candidates:
        if c is None:
            continue
        if time:
            if isinstance(c, datetime.datetime):
                items.append(c)
            elif isinstance(c, (*_IGNORED, numbers.Real)):
                continue
            else:
                raise Unsupported
        else:
            if isinstance(c, (*_IGNORED, datetime.datetime)):
                continue
            x = _num_scalar(c)
            if not math.isnan(x):
                items.append(x)
    if view is not None and not is_list:
        if has_none or not items:
            return 0, 0, None
        x = scalar(items[0])
        return bisect.bisect_left(view, x), bisect.bisect_right(view, x), None
    data = values()
    mask = pc.fill_null(pc.is_in(data, value_set=array(items)), False) if items else pa.repeat(pa.scalar(False), size)
    if has_none:
        mask = pc.or_(mask, pc.is_null(data))
    return 0, size, mask


# ---------------------------------------------------------------------------------------------------------------------
# the properties of a field as functions of coordinate indexes
# ---------------------------------------------------------------------------------------------------------------------

#: a property which is the same for every field of a variable: ("const", value); or one that varies with the index along
#: some dimensions: ("axis", positions, values, raw, kind) where ``values`` builds the flat array of the property
_Spec = tuple[Any, ...]


def _adjacent(var: Any, positions: Sequence[int]) -> bool:
    """The positions are ascending and next to each other among the non-spatial dimensions of the variable."""
    where = [var.others.index(p) for p in positions]
    return all(b == a + 1 for a, b in zip(where, where[1:]))


def _numeric(values: pa.Array) -> pa.Array:
    return values.cast(pa.float64())


def _numeric_ok(values: pa.Array) -> bool:
    return pa.types.is_integer(values.type) or pa.types.is_floating(values.type)


def _expand(var: Any, positions: Sequence[int], flat: pa.Array, which: int) -> pa.Array:
    """The flat values over the dimensions ``positions`` (a pair) repeated for the first or second dimension."""
    sizes = [var.array.shape[p] for p in positions]
    idx = _arange(sizes[0] * sizes[1])
    inner = sizes[1]
    if which == 0:
        j = pc.divide(idx, inner)
    else:
        j = pc.subtract(idx, pc.multiply(pc.divide(idx, inner), inner))
    return pc.take(flat, j)


def _is_reference(var: Any) -> bool:
    return var.time_pos is not None and (var.lead_pos is not None or var.valid is not None)


def _spec(var: Any, name: str) -> _Spec | None:
    coords = var.coords
    if name == "variable":
        return ("const", var.array.name)
    if name == "level_type":
        return ("const", None if var.level_pos is None else var.array.dims[var.level_pos])
    if name == "level":
        pos = var.level_pos
        if pos is None:
            return ("const", None)
        values = coords[pos].values
        if values is None or not _numeric_ok(values):
            return None
        raw = values if pa.types.is_int64(values.type) or pa.types.is_float64(values.type) else None
        return ("axis", (pos,), lambda: _numeric(values), raw, "num")
    if name == "member":
        pos = var.member_pos
        coord = None if pos is None else coords[pos]
        if coord is None or coord.kind not in ("number", "index"):
            return ("const", None)
        values = coord.values if coord.values is not None else _arange(coord.size)
        if not _numeric_ok(values):
            return None
        if pa.types.is_floating(values.type):
            return ("axis", (pos,), lambda: pc.trunc(_numeric(values)), None, "num")
        raw = values if pa.types.is_int64(values.type) else None
        return ("axis", (pos,), lambda: _numeric(values), raw, "num")
    if name == "reference_time":
        if not _is_reference(var):
            return ("const", None)
        return ("axis", (var.time_pos,), lambda: coords[var.time_pos].values, coords[var.time_pos].values, "time")
    if name == "valid_time":
        if var.valid is not None:
            positions, sizes, values = var.valid
            if list(positions) != sorted(positions):
                return None
            raw = values if len(positions) == 1 else None
            return ("axis", tuple(positions), lambda: values, raw, "time")
        if var.time_pos is not None and var.lead_pos is not None:
            positions = tuple(sorted((var.time_pos, var.lead_pos)))
            time_first = var.time_pos < var.lead_pos
            time, lead = coords[var.time_pos].values, coords[var.lead_pos].values
            if not _adjacent(var, positions):
                return None
            return (
                "axis",
                positions,
                lambda: pc.add(_expand(var, positions, time, 0 if time_first else 1), _expand(var, positions, lead, 1 if time_first else 0)),
                None,
                "time",
            )
        if var.time_pos is not None:
            values = coords[var.time_pos].values
            return ("axis", (var.time_pos,), lambda: values, values, "time")
        return ("const", var.scalar_time)
    if name == "step":
        pos = var.lead_pos
        if pos is None:
            return ("const", None) if not _is_reference(var) else None
        lead = coords[pos].values
        if lead.null_count and var.valid is not None:
            return None

        def hours() -> pa.Array:
            us = lead.cast(pa.int64()).cast(pa.float64())
            return pc.round(pc.divide(us, 3_600_000_000.0))

        return ("axis", (pos,), hours, None, "num")
    return None


def push(var: Any, name: str, wanted: Any, views: SortedViews) -> bool | list[Constraint] | None:
    """The effect of ``where(name=wanted)`` on ``var``: see the module documentation."""
    try:
        spec = _spec(var, name)
        if spec is None:
            return None
        if spec[0] == "const":
            stub = types.SimpleNamespace(**{name: spec[1]})
            return bool(_predicate(None, name, wanted)(stub))  # ty: ignore[invalid-argument-type]
        _, positions, values, raw, kind = spec
        if not _adjacent(var, positions):
            return None
        size = 1
        for p in positions:
            size *= var.array.shape[p]
        lo, hi, mask = _evaluate(values, size, raw, kind, wanted, views)
        return [Constraint(tuple(positions), lo, hi, mask)]
    except (Unsupported, ValueError, TypeError, OverflowError, pa.ArrowException):
        return None
