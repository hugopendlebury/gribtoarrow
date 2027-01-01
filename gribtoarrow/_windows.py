"""
Time windows of statistical fields (#23): de-accumulation, time-weighted means and max / min over windows.

An accumulated, averaged, max or min field covers a window ``start_step .. step`` of its run. The producers differ in
which windows they publish: ECMWF accumulates from the start of the run (``0-1, 0-2, ...``), GFS in 6 hour buckets
(``0-3, 0-6, 6-9, 6-12``), HRRR both run totals and hourly windows. This module turns whatever windows a source has
into the windows the caller wants.

How it works, and why it needs little memory:

1. **Scan.** The fields' metadata (variable, level, member, grid, run, window) are read; for GRIB only the headers,
   nothing is decoded. Each field keeps a locator (its byte offset for GRIB) and the message itself is dropped.
2. **Plan.** The fields of a *series* (same variable, level, level type, member, grid and run) are grouped by window
   start into *chains* sorted by end. Within a chain each window minus the previous one is the amount between their
   ends; the first window of a chain is an amount itself (a GFS ``6-9``). This is ``value - lag(value)`` over the
   chain, done on whole fields: the fields of a series share their grid, so the points line up. Where two
   derivations give the same window (HRRR) the one reading fewer fields wins. The native windows must tile the run,
   a break is a gap (``on_gap``). ``interval=`` sums native windows into regular ones (telescoping, so ECMWF 6 hour
   sums read 2 fields, not 7), ``cumulative=`` sums them from the start. Averages are done the same way on
   ``mean * length``. A max / min window can only be combined from windows inside it, never split.
3. **Decode.** The plan is walked in order; each input is decoded once (GRIB through `GribReader` random access, so
   the source order does not matter) and released after its last use. Memory is about one field per series in
   progress, plus the prefetch window: not the number of steps.

The same plan runs on an Arrow table (e.g. ``to_table()`` of several files), whose fields are its runs of rows.
"""

from __future__ import annotations

import collections
import dataclasses
import datetime
import os
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from typing import Any, Literal

import pyarrow as pa
import pyarrow.compute as _pc

from . import _longitudes, _means, _missing, _names, _rates, _variables

#: pyarrow.compute functions are generated at import time, which the type checkers can not see
pc: Any = _pc

OnGap = Literal["raise", "null", "skip"]
ClipNegative = Literal["auto"] | bool

_VALUE_COLUMNS = _names.VALUE_COLUMNS

#: Hours per ecCodes ``stepUnits``
_UNIT_HOURS = {
    "s": 1 / 3600,
    "m": 1 / 60,
    "15m": 0.25,
    "30m": 0.5,
    "h": 1.0,
    "3h": 3.0,
    "6h": 6.0,
    "12h": 12.0,
    "D": 24.0,
}

#: Accumulated variables which can't be negative: small negatives from packing are clipped to 0 by default
_NON_NEGATIVE = frozenset(
    {
        # ECMWF
        "tp", "cp", "lsp", "sf", "csf", "lsf", "ssrd", "strd", "ssrdc", "strdc", "tisr", "fdir", "cdir", "ro", "sro",
        "ssro", "lspf", "tsrc", "ilspf", "fzra",
        # NCEP
        "apcp", "acpcp", "ncpcp", "asnow", "frzr", "dswrf", "dlwrf", "uswrf", "ulwrf", "sdswrf", "sdlwrf", "suswrf",
        "sulwrf",
    }
)  # fmt: skip

#: Coordinate columns checked to line up between the fields of a table source
_COORDINATE_COLUMNS = (
    "Latitudes", "Longitudes", "latitude", "longitude", "nearestlatitude", "nearestlongitude", "lat", "lon",
    "grid_id", "point",  # the normalized Parquet layout
)  # fmt: skip

_STATISTICS = ("accum", "avg", "max", "min")


@dataclass(frozen=True, eq=False)
class _Field:
    """The metadata of one input field: enough to plan without decoding it."""

    series: tuple[Any, ...]  # variable, level, level_type, member, grid, reference_time, step units, statistic
    variable: str
    statistic: str
    start: int
    end: int
    hours: float  # hours per step unit
    reference_time: datetime.datetime | None
    source: int  # index of the reader (0 for a table)
    locator: Any  # GRIB: (offset, message_id); other readers: the field; table: (first row, row count)
    message_id: int | None
    param_id: int | None = None  # for the name and units of a rate (see _rates)

    @property
    def window(self) -> str:
        return f"{self.start}-{self.end}"


@dataclass(frozen=True)
class Degree:
    """The degree-day transform of a daily mean (`gribtoarrow.degree_days`): ``max(0, base - mean)`` (heating) or
    ``max(0, mean - base)`` (cooling) in K, times ``scale`` (9/5 for degrees Fahrenheit) and the window's days."""

    kind: str  # "heating", "cooling" (or "both" in a spec, which ``Derivation.expand`` splits)
    base: float  # in K
    scale: float = 1.0
    units: str = "K day"

    @property
    def short_name(self) -> str:
        return "hdd" if self.kind == "heating" else "cdd"


DEGREE_STEP_TYPE = "degree_days"


@dataclass(frozen=True, eq=False)
class _Output:
    """One output window: a weighted sum (accum / avg) or the max / min of its input fields."""

    series: tuple[Any, ...]
    statistic: str
    start: int
    end: int
    terms: tuple[tuple[_Field, float], ...]  # (field, weight); weights are of mean * length for avg
    template: _Field | None  # the field whose coordinates and identity the output takes (None: a gap with no field)
    missing: bool = False  # a window the fields can't give (a gap): no terms
    split: int = 0  # midrange: the terms before this are the max fields, the others the min fields
    degree: Degree | None = None  # the mean is turned into degree days (windows of 24 hours)


# ---------------------------------------------------------------------------------------------------------------------
# Plan


def _describe(series: tuple[Any, ...]) -> str:
    variable, level, level_type, member, _grid, reference, _units, _statistic = series
    parts = [repr(variable)]
    if level_type:
        parts.append(f"{level_type} {level}")
    if member is not None:
        parts.append(f"member {member}")
    if reference is not None:
        parts.append(f"run {reference:%Y-%m-%d %H:%M}")
    return " ".join(parts)


def _merge(*terms: Iterable[tuple[_Field, float]]) -> tuple[tuple[_Field, float], ...]:
    """The sum of several weighted sums, dropping the fields which cancel (the telescoping of run totals)."""
    weights: dict[_Field, float] = {}
    for part in terms:
        for field, weight in part:
            weights[field] = weights.get(field, 0.0) + weight
    return tuple((f, w) for f, w in weights.items() if abs(w) > 1e-12)


def _native_windows(fields: list[_Field], statistic: str) -> list[tuple[int, int, tuple[Any, ...]]]:
    """The finest windows the fields give, as (start, end, terms) sorted by start.

    The series is cut at every window start and end, and each piece is derived the cheapest way: a field with
    exactly that window, else the difference of two fields of one chain (same start, ``(0-6) - (0-5)``), preferring
    the latest start (smaller values, less cancellation), else the difference of two fields with the same end
    (``(0-6) - (5-6)`` is ``0-5``), preferring the earliest end. A piece which can't be derived is joined with the
    next ones until the window can be (a coarser window, e.g. a whole bucket), or skipped (a gap). So GFS buckets,
    ECMWF run totals and files holding both (HRRR, GFS 0.25 hourly: ``6-12`` and ``0-12``) all come out as
    consecutive windows."""
    scale = (lambda f: float(f.end - f.start)) if statistic == "avg" else (lambda f: 1.0)
    exact = {(f.start, f.end): f for f in fields}
    chains: dict[int, dict[int, _Field]] = collections.defaultdict(dict)
    closing: dict[int, dict[int, _Field]] = collections.defaultdict(dict)  # end -> start -> field
    for field in fields:
        chains[field.start][field.end] = field
        closing[field.end][field.start] = field
    latest_first = sorted(chains, reverse=True)
    earliest_end_first = sorted(closing)

    def derive(a: int, b: int) -> tuple[Any, ...] | None:
        field = exact.get((a, b))
        if field is not None:
            return ((field, scale(field)),)
        for start in latest_first:
            ends = chains[start]
            if start < a and a in ends and b in ends:
                later, earlier = ends[b], ends[a]
                return ((later, scale(later)), (earlier, -scale(earlier)))
        for end in earliest_end_first:
            starts = closing[end]
            if end > b and a in starts and b in starts:
                longer, shorter = starts[a], starts[b]
                return ((longer, scale(longer)), (shorter, -scale(shorter)))
        return None

    bounds = sorted({f.start for f in fields} | {f.end for f in fields})
    natives: list[tuple[int, int, tuple[Any, ...]]] = []
    i = 0
    while i < len(bounds) - 1:
        for j in range(i + 1, len(bounds)):
            terms = derive(bounds[i], bounds[j])
            if terms is not None:
                natives.append((bounds[i], bounds[j], terms))
                i = j
                break
        else:
            i += 1  # nothing derivable from here: a gap up to the next boundary
    return natives


def _covering(natives: list[tuple[int, int, tuple[Any, ...]]], a: int, b: int) -> list[Any] | None:
    """The native windows which tile [a, b] exactly, or None."""
    inside = [n for n in natives if n[0] >= a and n[1] <= b]
    if not inside or inside[0][0] != a or inside[-1][1] != b:
        return None
    if any(n2[0] != n1[1] for n1, n2 in zip(inside, inside[1:])):
        return None
    if any(n[0] < b and n[1] > b or n[0] < a < n[1] for n in natives):  # a native window crosses an end
        return None
    return inside


def _plan_series(fields: list[_Field], interval: int | None, cumulative: bool) -> list[_Output]:
    """The output windows of one series, gaps included (``missing``); the caller applies ``on_gap``."""
    series = fields[0].series
    statistic = fields[0].statistic
    label = _describe(series)
    seen: dict[tuple[int, int], _Field] = {}
    for field in fields:
        if (field.start, field.end) in seen:
            raise ValueError(
                f"{label}: several fields have the window {field.window}, so which to use is ambiguous (the same "
                "file given twice, or an ensemble read without its member?)"
            )
        seen[(field.start, field.end)] = field
    first = min(f.start for f in fields)
    last = max(f.end for f in fields)

    Terms = tuple[tuple[_Field, float], ...]
    windows: list[tuple[int, int, Terms | None]] = []  # None: a window the fields can't give
    if statistic in ("max", "min"):
        if interval is None and not cumulative:
            raise ValueError(
                f"{label}: a {statistic} window can't be split into shorter ones; pass interval= (windows made of the "
                "fields inside them) or cumulative=True"
            )
        targets = (
            [(first, b) for b in sorted({f.end for f in fields})]
            if interval is None
            else [(t, t + interval) for t in range(first, last - interval + 1, interval)]
        )
        for a, b in targets:
            inside = sorted((f for f in fields if f.start >= a and f.end <= b), key=lambda f: (f.start, f.end))
            reach = a
            for f in inside:
                if f.start > reach:
                    break
                reach = max(reach, f.end)
            windows.append((a, b, tuple((f, 1.0) for f in inside) if inside and reach == b else None))
    else:
        natives = _native_windows(fields, statistic)
        scale = float if statistic == "avg" else (lambda _: 1.0)

        def whole(a: int, b: int) -> Terms | None:
            """A field with exactly the window ``a-b``: better than a sum of pieces (no packing error adds up)."""
            field = seen.get((a, b))
            return None if field is None else ((field, scale(b - a)),)

        if interval is not None and not cumulative:
            for t in range(first, last - interval + 1, interval):
                inside = _covering(natives, t, t + interval)
                pieces = None if inside is None else _merge(*(n[2] for n in inside))
                windows.append((t, t + interval, whole(t, t + interval) or pieces))
        else:
            running: Terms | None = ()
            expected = natives[0][0]
            for a, b, terms in natives:
                if a > expected:
                    if not cumulative:
                        windows.append((expected, a, None))
                    running = None  # a total from the start can't be known after a gap
                if cumulative:
                    running = whole(first, b) or (None if running is None else _merge(running, terms))
                    windows.append((first, b, running))
                else:
                    windows.append((a, b, terms))
                expected = b

    outputs: list[_Output] = []
    for a, b, terms in windows:
        if terms is None:
            ending = [f for f in fields if f.end == b]
            outputs.append(_Output(series, statistic, a, b, (), ending[0] if ending else None, missing=True))
            continue
        ends = [f for f, _ in terms if f.end == b]
        template = ends[0] if ends else max((f for f, _ in terms), key=lambda f: f.end)
        outputs.append(_Output(series, statistic, a, b, terms, template))
    return outputs


def _instant_targets(steps: list[int], interval: int | None, cumulative: bool) -> list[tuple[int, int]]:
    first, last = steps[0], steps[-1]
    if interval is None:
        return [(first, b) for b in steps[1:]] if cumulative else list(zip(steps, steps[1:]))
    ends = range(first + interval, last + 1, interval)
    return [(first, b) for b in ends] if cumulative else [(b - interval, b) for b in ends]


def _plan_instants(fields: list[_Field], interval: int | None, cumulative: bool) -> list[_Output]:
    """The time means of a series of instantaneous fields (``2t`` every hour) over windows, by the trapezoidal rule:
    each step between two fields counts their average, so uneven steps (hourly, then 3 hourly) are weighted by the
    time they cover. A window needs a field at its start and its end; in between, the fields there are are used (a
    missing step in the middle is bridged linearly)."""
    label = _describe(fields[0].series)
    at: dict[int, _Field] = {}
    for field in fields:
        if field.end in at:
            raise ValueError(
                f"{label}: several fields have the step {field.end}, so which to use is ambiguous (the same file "
                "given twice, or an ensemble read without its member?)"
            )
        at[field.end] = field
    steps = sorted(at)
    if len(steps) < 2:
        return []
    outputs: list[_Output] = []
    for a, b in _instant_targets(steps, interval, cumulative):
        if a not in at or b not in at:
            ending = at.get(b)
            outputs.append(_Output(fields[0].series, "avg", a, b, (), ending, missing=True))
            continue
        inside = [s for s in steps if a <= s <= b]
        weights: dict[int, float] = collections.defaultdict(float)
        for s0, s1 in zip(inside, inside[1:]):
            weights[s0] += (s1 - s0) / 2
            weights[s1] += (s1 - s0) / 2
        terms = tuple((at[s], weights[s]) for s in inside)
        outputs.append(_Output(fields[0].series, "avg", a, b, terms, at[b]))
    return outputs


def _plan_midrange(highs: list[_Field], lows: list[_Field], interval: int | None, cumulative: bool) -> list[_Output]:
    """(max + min) / 2 over windows: the max fields and the min fields of a variable are combined over each window
    (as `_plan_series` does for max / min; without interval or cumulative, the windows as stored), then paired."""
    Terms = tuple[tuple[_Field, float], ...]

    def windows(fields: list[_Field]) -> dict[tuple[int, int], Terms | None]:
        if not fields:
            return {}
        if interval is None and not cumulative:
            exact: dict[tuple[int, int], Terms | None] = {}
            for field in fields:
                if (field.start, field.end) in exact:
                    raise ValueError(
                        f"{_describe(field.series)}: several {field.statistic} fields have the window {field.window}, "
                        "so which to use is ambiguous"
                    )
                exact[(field.start, field.end)] = ((field, 1.0),)
            return exact
        return {(o.start, o.end): (None if o.missing else o.terms) for o in _plan_series(fields, interval, cumulative)}

    high, low = windows(highs), windows(lows)
    every = highs + lows
    series = every[0].series[:7] + ("midrange",)
    outputs: list[_Output] = []
    for a, b in sorted(set(high) | set(low)):
        h, lo = high.get((a, b)), low.get((a, b))
        if not h or not lo:
            ending = [f for f in every if f.end == b]
            outputs.append(_Output(series, "midrange", a, b, (), ending[0] if ending else None, missing=True))
            continue
        terms = h + lo
        ends = [f for f, _ in terms if f.end == b]
        template = ends[0] if ends else max((f for f, _ in terms), key=lambda f: f.end)
        outputs.append(_Output(series, "midrange", a, b, terms, template, split=len(h)))
    return outputs


def group_key(field: _Field, midrange: bool) -> tuple[Any, ...]:
    """The fields planned together: a series, or for a midrange the max and min series of a variable."""
    return field.series[:7] if midrange else field.series


def plans(field: _Field) -> bool:
    """Whether a field takes part in a plan: a 0-0 window (step 0 of a run total) holds nothing."""
    return field.end > field.start or field.statistic == "instant"


def plan_group(
    fields: list[_Field], interval: int | None, cumulative: bool, midrange: bool, degree: Degree | None = None
) -> list[_Output]:
    """The output windows of the fields of one `group_key`, gaps included (``missing``). With ``degree`` they must be
    24 hours long, and are marked as degree days."""
    outputs = _plan_group(fields, interval, cumulative, midrange)
    if degree is None:
        return outputs
    hours = fields[0].hours
    for output in outputs:
        length = (output.end - output.start) * hours
        if abs(length - 24.0) > 1e-9:
            raise ValueError(
                f"{_describe(fields[0].series)} {output.start}-{output.end}: degree days are of daily means, so the "
                f"windows must be 24 hours long, not {length:g} h (interval=24 with hourly steps)"
            )
    return [dataclasses.replace(output, degree=degree) for output in outputs]


def _plan_group(fields: list[_Field], interval: int | None, cumulative: bool, midrange: bool) -> list[_Output]:
    if midrange:
        highs = [f for f in fields if f.statistic == "max"]
        lows = [f for f in fields if f.statistic == "min"]
        return _plan_midrange(highs, lows, interval, cumulative)
    if fields[0].statistic == "instant":
        return _plan_instants(fields, interval, cumulative)
    return _plan_series(fields, interval, cumulative)


def _plan(
    fields: list[_Field], interval: int | None, cumulative: bool, on_gap: OnGap, midrange: bool = False,
    degree: Degree | None = None,
) -> list[_Output]:  # fmt: skip
    if interval is not None and (not isinstance(interval, int) or isinstance(interval, bool) or interval < 1):
        raise ValueError(f"interval must be a positive whole number of steps, not {interval!r}")
    _check_on_gap(on_gap)
    by_series: dict[tuple[Any, ...], list[_Field]] = {}
    for field in fields:
        if plans(field):
            by_series.setdefault(group_key(field, midrange), []).append(field)
    outputs: list[_Output] = []
    for series_fields in by_series.values():
        for output in plan_group(series_fields, interval, cumulative, midrange, degree):
            if output.missing and output.template is None:
                # a gap needs a field of the series for its coordinates and identity: the nearest one
                nearest = min(series_fields, key=lambda f: abs(f.end - output.end))
                output = dataclasses.replace(output, template=nearest)
            outputs.append(output)
    return _apply_on_gap(outputs, on_gap, "")


def _check_on_gap(on_gap: str) -> None:
    if on_gap not in ("raise", "null", "skip"):
        raise ValueError(f"on_gap must be 'raise', 'null' or 'skip', not {on_gap!r}")


def _apply_on_gap(outputs: list[_Output], on_gap: str, where: str) -> list[_Output]:
    """Raises for the gaps (``on_gap="raise"``), or keeps them as null windows ("null") or drops them ("skip")."""
    gaps = [o for o in outputs if o.missing]
    if gaps and on_gap == "raise":
        listed = [f"{_describe(o.series)} {o.start}-{o.end}" for o in gaps]
        shown = "; ".join(listed[:5]) + (f"; ... ({len(listed)} in all)" if len(listed) > 5 else "")
        raise ValueError(
            f"windows missing from the source (a step is missing, or the windows don't tile them): {shown}{where}. "
            "Pass on_gap='null' to output them with null values or on_gap='skip' to leave them out"
        )
    return [o for o in outputs if not o.missing] if on_gap == "skip" else outputs


# ---------------------------------------------------------------------------------------------------------------------
# Combine


def _value_name(table: pa.Table) -> str:
    name = next((n for n in _VALUE_COLUMNS if n in table.column_names), None)
    if name is None:
        raise ValueError(f"no value column ({' or '.join(_VALUE_COLUMNS)}) in {table.column_names}")
    return name


def _values(table: pa.Table) -> pa.Array:
    return pc.cast(table[_value_name(table)].combine_chunks(), pa.float64())


def _check_aligned(output: _Output, tables: list[pa.Table]) -> None:
    first = tables[0]
    for other in tables[1:]:
        if other.num_rows != first.num_rows:
            raise ValueError(
                f"{_describe(output.series)} {output.start}-{output.end}: the fields have {first.num_rows} and "
                f"{other.num_rows} rows, so their points don't line up"
            )
        for name in _COORDINATE_COLUMNS:
            if name in first.column_names and name in other.column_names and not first[name].equals(other[name]):
                raise ValueError(
                    f"{_describe(output.series)} {output.start}-{output.end}: the fields are not on the same points "
                    f"(column {name} differs)"
                )


def _combined_values(output: _Output, tables: list[pa.Table], n: int, *, rate: bool, clip: bool) -> pa.Array:
    """`_plain_values`, as degree days if the output is (nulls stay null)."""
    values = _plain_values(output, tables, n, rate=rate, clip=clip)
    degree = output.degree
    if degree is None or output.missing:
        return values
    base = pa.scalar(degree.base, pa.float64())
    excess = pc.subtract(base, values) if degree.kind == "heating" else pc.subtract(values, base)
    days = (output.end - output.start) * (output.template.hours if output.template is not None else 1.0) / 24.0
    factor = degree.scale * days
    values = pc.max_element_wise(excess, pa.scalar(0.0, pa.float64()), skip_nulls=False)
    return values if factor == 1.0 else pc.multiply(values, pa.scalar(factor, pa.float64()))


def _plain_values(output: _Output, tables: list[pa.Table], n: int, *, rate: bool, clip: bool) -> pa.Array:
    """The values of an output window from the tables of its terms (in order): a weighted sum (accum, avg: divided by
    the window length), or the max / min; nulls for a gap."""
    if output.missing:
        return pa.nulls(n, pa.float64())
    if output.statistic == "midrange":
        arrays = [_values(t) for t in tables]
        highs, lows = arrays[: output.split], arrays[output.split :]
        high = highs[0] if len(highs) == 1 else pc.max_element_wise(*highs, skip_nulls=False)
        low = lows[0] if len(lows) == 1 else pc.min_element_wise(*lows, skip_nulls=False)
        return pc.divide(pc.add(high, low), pa.scalar(2.0, pa.float64()))
    if output.statistic in ("max", "min"):
        arrays = [_values(t) for t in tables]
        combine = pc.max_element_wise if output.statistic == "max" else pc.min_element_wise
        return arrays[0] if len(arrays) == 1 else combine(*arrays, skip_nulls=False)
    values = None
    for (_, weight), table in zip(output.terms, tables):
        part = _values(table)
        if weight != 1.0:
            part = pc.multiply(part, pa.scalar(weight, pa.float64()))
        values = part if values is None else pc.add(values, part)
    length = output.end - output.start
    if output.statistic == "avg":
        values = pc.divide(values, pa.scalar(float(length), pa.float64()))
    if clip:
        values = pc.if_else(pc.less(values, 0.0), pa.scalar(0.0, pa.float64()), values)
    if rate:
        hours = output.template.hours if output.template is not None else 1.0
        known = rate_of(output)
        if known is None:  # per hour, in the units of the source
            values = pc.divide(values, pa.scalar(length * hours, pa.float64()))
        else:  # per second, in the units of the ecCodes parameter
            values = pc.multiply(values, pa.scalar(known.factor / (length * hours * 3600.0), pa.float64()))
    return values


def rate_of(output: _Output) -> _rates.Rate | None:
    """The ecCodes time-mean rate of an accumulated output, or None (not accumulated, or not known)."""
    if output.statistic != "accum" or output.template is None:
        return None
    return _rates.of(output.template.param_id)


def renamed(output: _Output, rate: bool) -> tuple[str, int | None] | None:
    """The ``shortName`` and ``paramId`` an output takes instead of its source's, or None to keep them: ecCodes'
    parameter for a rate (`_rates`) or for the time mean of an instantaneous variable (`_means`); for a midrange
    ``midrange_<variable>``, which no ecCodes parameter is (so no paramId); for degree days ``hdd_<variable>`` /
    ``cdd_<variable>``, likewise."""
    if output.degree is not None:
        return f"{output.degree.short_name}_{output.series[0]}", None
    if output.statistic == "midrange":
        return f"midrange_{output.series[0]}", None
    template = output.template
    if template is None:
        return None
    if output.statistic == "avg" and template.statistic == "instant":
        mean = _means.of(template.param_id)
        return None if mean is None else (mean.short_name, mean.param_id)
    known = rate_of(output) if rate else None
    return None if known is None else (known.short_name, known.param_id)


def _combine(
    output: _Output,
    tables: list[pa.Table],
    template: pa.Table,
    *,
    check: bool,
    rate: bool,
    clip: bool,
) -> pa.Table:
    if check:
        _check_aligned(output, tables)
    values = _combined_values(output, tables, template.num_rows, rate=rate, clip=clip)
    table = _identity(output, template, values)
    known = renamed(output, rate)
    if known is not None:
        for name, value in (("shortName", known[0]), ("parameterId", known[1])):
            if name in table.column_names:
                column_type = table.schema.field(name).type
                if pa.types.is_dictionary(column_type):
                    column_type = column_type.value_type
                index = table.column_names.index(name)
                table = table.set_column(index, name, pa.repeat(pa.scalar(value, column_type), table.num_rows))
    return table


def _identity(output: _Output, template: pa.Table, values: pa.Array) -> pa.Table:
    """The template's table with the output's window, valid time, member and values."""
    n = template.num_rows
    table = _variables.strip(template)
    names = table.column_names

    def put(name: str, array: pa.Array, after: str | None) -> None:
        nonlocal table, names
        if name in names:
            table = table.set_column(names.index(name), name, array)
        else:
            position = names.index(after) + 1 if after in names else len(names)
            table = table.add_column(position, name, array)
        names = table.column_names

    template_field = output.template
    assert template_field is not None
    exact = template_field.end == output.end and len(output.terms) == 1 and not output.missing
    message_id = template_field.message_id if exact else None
    if "message_id" in names:
        put("message_id", pa.repeat(pa.scalar(message_id, pa.int64()), n), None)
    put("step", pa.repeat(pa.scalar(output.end, pa.int64()), n), "parameterId" if "parameterId" in names else None)
    put("startStep", pa.repeat(pa.scalar(output.start, pa.int64()), n), "step")
    reference = template_field.reference_time
    if reference is not None and "datetime" in names:
        valid = reference + datetime.timedelta(hours=output.end * template_field.hours)
        put("datetime", pa.repeat(pa.scalar(valid, table.schema.field("datetime").type), n), None)
    member = output.series[3]
    if "member" not in names:
        put("member", pa.repeat(pa.scalar(member, pa.int64()), n), "datetime")
    value_name = _value_name(table)
    table = table.set_column(names.index(value_name), value_name, values)
    return table


# ---------------------------------------------------------------------------------------------------------------------
# Sources


def _is_reader(source: Any) -> bool:
    return hasattr(source, "map") and hasattr(source, "_field_table")


def _is_table(source: Any) -> bool:
    return isinstance(source, (pa.Table, pa.RecordBatch)) or (
        hasattr(source, "__arrow_c_stream__") and not _is_reader(source) and not hasattr(source, "get_data")
    )


def _readers(source: Any) -> list[Any] | None:
    """The readers of ``source`` (a reader, a path, or a list of them), or None for a table."""
    from ._open import open as open_source

    if _is_reader(source):
        return [source]
    if isinstance(source, (str, os.PathLike)):
        return [open_source(source)]
    if isinstance(source, (list, tuple)):
        if not source:
            raise ValueError("no source given (an empty list)")
        return [s if _is_reader(s) else open_source(s) for s in source]
    return None


def _wanted(variable: str | Iterable[str] | None) -> set[str] | None:
    return None if variable is None else ({variable} if isinstance(variable, str) else set(variable))


_TABLE_KEYS = (
    "message_id", "shortName", "parameterId", "step", "startStep", "level", "typeOfLevel", "datetime", "member",
)  # fmt: skip


def _scan_table(table: pa.Table, roles: Roles) -> list[_Field]:
    """The fields of a table: its runs of rows with the same identity (as `to_table` writes them)."""
    _check_table_columns(table.column_names)
    keys = [k for k in _TABLE_KEYS if k in table.column_names]
    n = table.num_rows
    if n == 0:
        return []
    change = None
    for key in keys:
        column = table[key].combine_chunks()
        if pa.types.is_dictionary(column.type):
            column = column.dictionary_decode()
        a, b = column.slice(1), column.slice(0, n - 1)
        differs = pc.fill_null(pc.not_equal(a, b), False)
        differs = pc.or_(differs, pc.not_equal(pc.is_null(a), pc.is_null(b)))
        change = differs if change is None else pc.or_(change, differs)
    boundaries = pc.indices_nonzero(change).to_pylist() if change is not None else []
    starts = [0, *(i + 1 for i in boundaries)]
    counts = [b - a for a, b in zip(starts, [*starts[1:], n])]
    firsts = table.select(keys).take(pa.array(starts, pa.int64())).to_pylist()
    fields = [_table_field(first, count, (start, count), roles) for first, start, count in zip(firsts, starts, counts)]
    return [f for f in fields if f is not None]


#: shortName -> (the variable and statistic it is planned under), of a table or Parquet source (see
#: `Derivation.table_roles`)
Roles = dict[str, tuple[str, str]]


def _table_field(identity: dict[str, Any], count: int, locator: Any, roles: Roles) -> _Field | None:
    """The field of a table (or Parquet) run of ``count`` rows with the identity columns ``identity`` (as `to_table`
    writes them: steps in hours), or None if its variable isn't wanted."""
    role = roles.get(identity["shortName"])
    if role is None:
        return None
    name, statistic = role
    step, start_step = identity["step"], identity["startStep"]
    if start_step == step:
        if statistic == "avg":
            statistic = "instant"  # a sample of an instantaneous variable, averaged over time
        else:
            start_step = 0  # a run total stored as an instantaneous field (MetNo): from the start of the run
    valid = identity["datetime"]
    reference = None if valid is None or step is None else valid - datetime.timedelta(hours=step)
    level = identity.get("level")
    level_type = identity.get("typeOfLevel")
    member = identity.get("member")
    series = (name, level, level_type, member, count, reference, "h", statistic)
    return _Field(
        series, name, statistic, start_step, step, 1.0, reference, 0, locator, identity.get("message_id"),
        identity.get("parameterId"),
    )  # fmt: skip


def _check_table_columns(names: Iterable[str]) -> None:
    present = set(names)
    for name in ("shortName", "step", "startStep", "datetime"):
        if name not in present:
            hint = (
                " (tables from to_table / to_parquet have it since 0.4; or add it: the start of each field's window)"
                if name == "startStep"
                else ""
            )
            raise ValueError(f"the table has no {name!r} column{hint}")


# ---------------------------------------------------------------------------------------------------------------------
# Table functions


def _table_windows(table: pa.Table, derivation: Any) -> pa.Table:
    """The windows of a table source (in memory already): planned over its runs of rows, combined from slices."""
    outputs = _table_outputs(table, derivation)
    read = lambda f, whole: table.slice(*f.locator)  # noqa: E731
    return _concat(list(_output_tables(outputs, read, derivation.rate, derivation.clip_negative)))


def _table_outputs(table: pa.Table, derivation: Any) -> list[_Output]:
    roles = source_roles(derivation, "a table")
    fields = _scan_table(table, roles)
    if not fields:
        raise ValueError(f"no field of {_listed(roles)} found in the table")
    return _plan(fields, derivation.interval, derivation.cumulative, derivation.on_gap, derivation.midrange, derivation.degree)


def source_roles(derivation: Any, what: str) -> Roles:
    """The roles of the variables of a table or Parquet source, which must be named."""
    if derivation.variables is None and not derivation.midrange:
        raise ValueError(
            f"{what} does not say which of its fields are accumulated / averaged: name them with variable="
        )
    return derivation.table_roles()


def _listed(roles: Roles) -> str:
    names = sorted(roles)
    return repr(names[0]) if len(names) == 1 else repr(names)


def _output_tables(
    outputs: list[_Output], read: Callable[[_Field, bool], pa.Table], rate: bool, clip_negative: ClipNegative
) -> Iterator[pa.Table]:
    """The table of each output window (of a table or Parquet source), in plan order. ``read(field, whole)`` gives a
    field's rows: all its columns for the template (``whole``), at least its values and coordinates for a term."""
    for output in outputs:
        template = output.template
        assert template is not None
        whole = read(template, True)
        tables = [whole if f is template else read(f, False) for f, _ in output.terms]
        clip = output.statistic == "accum" and (
            clip_negative is True or (clip_negative == "auto" and output.series[0].lower() in _NON_NEGATIVE)
        )
        yield _combine(output, tables, whole, check=True, rate=rate, clip=clip)


def _concat(tables: list[pa.Table]) -> pa.Table:
    if not tables:
        return pa.table({})
    return pa.concat_tables(tables, promote_options="default")


def _reader_windows(
    source: Any,
    derivation: Any,
    search: Any,
    max_workers: int | None,
    with_locations: bool | None,
    names: _names.ColumnNames | None,
    longitudes: _longitudes.Longitudes | None,
) -> pa.Table:
    """The derived fields of the readers of ``source`` (a list of files: each gives the windows ending in it, and
    the others are where it looks for the rest)."""
    readers = _source_readers(source)
    tables = list(_derived_tables(readers, derivation, search, max_workers, with_locations))
    if not derivation.cumulative:  # (cumulative windows after a gap are gaps already, raised by the file they end in)
        tables = _tile(tables, derivation.on_gap)
    if not tables:
        return pa.table({})
    first = readers[0] if readers else None  # the first reader's own settings apply
    return _names.apply(
        _concat(tables), _names.resolve(names, first), _longitudes.resolve(longitudes, first), _window_missing(first)
    )


def _window_missing(reader: Any) -> float | None:
    """What the missing points of a window output are replaced with: the ``missing`` setting of the first reader (a
    window has no marker of its own, so ``"file"`` leaves them null); None leaves the nulls."""
    return _missing.replacement(_missing.resolve(None, reader), lambda: None)


def _source_readers(source: Any) -> list[Any]:
    readers = _readers(source)
    if readers is None:
        raise TypeError(
            "the source must be a reader, a path, a list of readers / paths, an Arrow table or a to_parquet dataset, "
            f"not {type(source).__name__}"
        )
    return readers


def _derived_tables(
    readers: list[Any], derivation: Any, search: Any, max_workers: int | None, with_locations: bool | None
) -> Iterator[pa.Table]:
    """The table of each derived field of the readers, in file order (each reader decodes in parallel)."""
    from ._derived import DerivedField

    if search is None:
        paths = [r._core.getFilePath() for r in readers if hasattr(getattr(r, "_core", None), "getFilePath")]
        search = [p for p in paths if p and os.path.isfile(p)] if len(readers) > 1 else "directory"
    for reader in readers:
        saved = reader._derived
        reader.with_derived(derivation, original="drop", search=search)
        try:
            use = reader._selects_points() if with_locations is None else with_locations

            def build(field: Any, reader: Any = reader, use: bool = use) -> pa.Table | None:
                if not isinstance(field, DerivedField):
                    return None
                return reader._field_table(field, use).drop_columns(["derived"])

            yield from (t for t in reader.map(build, ordered=True, max_workers=max_workers) if t is not None)
        finally:
            reader._derived = saved


def _series_of(table: pa.Table) -> tuple[tuple[Any, ...], int, int]:
    """(series, start, end) of a window's table."""
    first = table.slice(0, 1).to_pylist()[0]
    step, start, valid = first.get("step"), first.get("startStep"), first.get("datetime")
    reference = None if valid is None or step is None else valid - datetime.timedelta(hours=step)
    return (first.get("shortName"), first.get("level"), first.get("typeOfLevel"), first.get("member"), reference), start, step


def _gaps(windows: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """The windows missing between ``windows`` (start, end) of a series."""
    ordered = sorted(windows)
    return [(end, start) for (_, end), (start, _) in zip(ordered, ordered[1:]) if start > end]


def _raise_gaps(gaps: list[str]) -> None:
    shown = "; ".join(gaps[:5]) + (f"; ... ({len(gaps)} in all)" if len(gaps) > 5 else "")
    raise ValueError(
        f"windows missing from the source (no file gives them: a step is missing): {shown}. Pass on_gap='null' to "
        "output them with null values or on_gap='skip' to leave them out"
    )


def _tile(tables: list[pa.Table], on_gap: str) -> list[pa.Table]:
    """Checks that the windows of each series tile, over all the files of a list: a window ending in a file which is
    not in the list (GFS f006 missing: 3-6) is a gap that no single file sees."""
    series: dict[tuple[Any, ...], list[tuple[int, int, pa.Table]]] = collections.defaultdict(list)
    for table in tables:
        key, start, end = _series_of(table)
        series[key].append((start, end, table))
    out: list[pa.Table] = []
    gaps: list[str] = []
    for key, windows in series.items():
        windows.sort(key=lambda w: (w[0], w[1]))
        for a, b in _gaps([(w[0], w[1]) for w in windows]):
            gaps.append(f"{key[0]!r} {a}-{b}")
            if on_gap == "null":
                out.append(_null_window(windows[0][2], a, b))
        out.extend(t for _, _, t in windows)
    if gaps and on_gap == "raise":
        _raise_gaps(gaps)
    return out


def _tiled_stream(tables: Iterable[pa.Table], on_gap: str) -> Iterator[pa.Table]:
    """`_tile` for a stream: the tables pass through as they come; the gaps between files are known once every file
    has been read, so they raise (or their null windows are yielded) at the end. Holds one table per series for
    ``on_gap="null"`` (the coordinates of its null windows), else only the windows' steps."""
    series: dict[tuple[Any, ...], list[tuple[int, int]]] = collections.defaultdict(list)
    neighbours: dict[tuple[Any, ...], pa.Table] = {}
    for table in tables:
        key, start, end = _series_of(table)
        series[key].append((start, end))
        if on_gap == "null":
            neighbours.setdefault(key, table)
        yield table
    gaps = [(key, a, b) for key, windows in series.items() for a, b in _gaps(windows)]
    if gaps and on_gap == "raise":
        _raise_gaps([f"{key[0]!r} {a}-{b}" for key, a, b in gaps])
    if on_gap == "null":
        for key, a, b in gaps:
            yield _null_window(neighbours[key], a, b)


def _null_window(neighbour: pa.Table, start: int, end: int) -> pa.Table:
    """A window of null values with the coordinates of a neighbouring window of its series."""
    n = neighbour.num_rows
    table = neighbour
    valid = neighbour["datetime"][0].as_py() + datetime.timedelta(hours=end - neighbour["step"][0].as_py())
    for name, value in (("step", end), ("startStep", start), ("datetime", valid), ("message_id", None)):
        if name in table.column_names:
            column_type = table.schema.field(name).type
            table = table.set_column(table.column_names.index(name), name, pa.repeat(pa.scalar(value, column_type), n))
    name = _value_name(table)
    return table.set_column(table.column_names.index(name), name, pa.nulls(n, table.schema.field(name).type))


def _dispatch(
    source: Any,
    variable: Any,
    derivation: Any,
    *,
    statistic: str,
    search: Any,
    max_workers: int | None,
    with_locations: bool | None,
    names: _names.ColumnNames | None,
    longitudes: _longitudes.Longitudes | None,
) -> pa.Table:
    from . import _parquet_windows

    parts = derivation.expand()
    in_memory = _is_table(source) or _parquet_windows.parquet_files(source) is not None
    if len(parts) > 1 and in_memory:  # method="both" (readers expand it in with_derived, reading each file once)
        tables = [
            _dispatch(source, variable, part, statistic=statistic, search=search, max_workers=max_workers,
                      with_locations=with_locations, names=names, longitudes=longitudes)  # fmt: skip
            for part in parts
        ]
        return _concat(tables)
    files = _parquet_windows.parquet_files(source)
    if files is not None:
        return _parquet_windows.parquet_windows(files, derivation)
    if not _is_table(source):
        result = _reader_windows(source, derivation, search, max_workers, with_locations, names, longitudes)
        if result.num_columns == 0:
            of = "" if variable is None else f" of {variable!r}"
            raise ValueError(f"no {statistic} window{of} found")
        return result
    from ._reader import _to_table

    return _table_windows(_to_table(source), derivation)


def _dispatch_fields(
    source: Any,
    variable: Any,
    derivation: Any,
    *,
    statistic: str,
    search: Any,
    max_workers: int | None,
    with_locations: bool | None,
    names: _names.ColumnNames | None,
    longitudes: _longitudes.Longitudes | None,
) -> Iterator[pa.Table]:
    """`_dispatch`, one table per window. A table or Parquet source is planned here, so its gaps raise now; readers
    are planned file by file as the iteration reaches them."""
    from . import _parquet_windows

    parts = derivation.expand()
    in_memory = _is_table(source) or _parquet_windows.parquet_files(source) is not None
    if len(parts) > 1 and in_memory:  # method="both" (readers expand it in with_derived, reading each file once)
        streams = [
            _dispatch_fields(source, variable, part, statistic=statistic, search=search, max_workers=max_workers,
                             with_locations=with_locations, names=names, longitudes=longitudes)  # fmt: skip
            for part in parts
        ]
        return (table for stream in streams for table in stream)
    files = _parquet_windows.parquet_files(source)
    if files is not None:
        return _parquet_windows.parquet_window_tables(files, derivation)
    if _is_table(source):
        from ._reader import _to_table

        table = _to_table(source)
        outputs = _table_outputs(table, derivation)
        read = lambda f, whole: table.slice(*f.locator)  # noqa: E731
        return _output_tables(outputs, read, derivation.rate, derivation.clip_negative)
    readers = _source_readers(source)
    first = readers[0] if readers else None  # the first reader's own settings apply
    naming, lons = _names.resolve(names, first), _longitudes.resolve(longitudes, first)
    return _reader_fields(readers, variable, statistic, derivation, search, max_workers, with_locations, naming, lons)


def _reader_fields(
    readers: list[Any], variable: Any, statistic: str, derivation: Any, search: Any, max_workers: int | None,
    with_locations: bool | None, naming: Any, lons: Any,
) -> Iterator[pa.Table]:  # fmt: skip
    tables = _derived_tables(readers, derivation, search, max_workers, with_locations)
    if not derivation.cumulative:
        tables = _tiled_stream(tables, derivation.on_gap)
    found = False
    for table in tables:
        found = True
        yield _names.apply(table, naming, lons, _window_missing(readers[0] if readers else None))
    if not found:
        of = "" if variable is None else f" of {variable!r}"
        raise ValueError(f"no {statistic} window{of} found")


_SOURCE_DOC = """source : reader, path, list of readers / paths, Arrow table or Parquet dataset
        A `GribReader` / `ZarrReader` (its ``where`` / ``with_locations`` / ``with_conversions`` apply; it is left as
        it was), a path opened with `gribtoarrow.open`, or a list of them: one file per step (GFS, HRRR), in any order.
        Or a table from ``to_table()`` (several files concatenated is fine) with the ``startStep`` column; its fields
        are its runs of rows, its steps are taken as hours, and ``variable`` must be given. Or the path of a Parquet
        file or dataset directory written by ``to_parquet`` (either layout; several runs in one directory is fine),
        read one field at a time: its fields are found from the row group statistics, and ``variable`` must be
        given."""

_SEARCH_DOC = """search : "directory", "file" or paths, optional
        Where a reader looks for the fields it lacks, as in ``with_derived``. By default the other files of the list,
        or the same directory for a single reader."""


def deaccumulate(
    source: Any,
    variable: str | Iterable[str] | None = None,
    *,
    interval: int | None = None,
    cumulative: bool = False,
    rate: bool = False,
    step_type: str | None = None,
    on_gap: OnGap = "raise",
    clip_negative: ClipNegative = "auto",
    search: Any = None,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> pa.Table:
    """
    The amounts of accumulated fields (precipitation, radiation ...) over consecutive windows, as one table.

    ECMWF accumulates from the start of the run (``0-1, 0-2, ...``), GFS in 6 hour buckets (``0-3, 0-6, 6-9,
    6-12``), HRRR has both run totals and hourly windows. Each output row holds the amount fallen between
    ``startStep`` and ``step`` (``datetime`` is the end), computed from the fields of the same variable, level,
    member, grid and run: never across a missing step. This is ``with_derived(deaccumulated(...), original="drop")``
    collected into a table; use that on a reader to stream, or to keep the original fields too.

    Parameters
    ----------
    {source}
    variable : str or iterable of str, optional
        The variables (``shortName``); by default every field whose ``step_type`` is ``accum``.
    interval, cumulative, rate, step_type, on_gap, clip_negative
        As for `gribtoarrow.deaccumulated`.
    {search}
    max_workers : int, optional
        Threads decoding the fields.
    with_locations : bool, optional
        Use the locations / shapes set on the readers (default: if they have any) or the whole grids.
    names, longitudes : optional
        The column names and output longitudes, as for `GribReader.to_table`.

    Returns
    -------
    pyarrow.Table
        The columns of ``to_table()``, one field per window: ``startStep`` / ``step`` are the window and ``Values``
        the amount, in the units of the source (with ``rate=True``, the rate: see `deaccumulated`). ``message_id``
        is null.

    Examples
    --------
    >>> hourly = gribtoarrow.deaccumulate(gribtoarrow.GribReader("ecmwf.grib2"), "tp", interval=1)
    >>> three_hourly = gribtoarrow.deaccumulate(["gfs.f003", "gfs.f006", "gfs.f009", "gfs.f012"], "tp")
    """
    from ._derived import deaccumulated

    derivation = deaccumulated(
        variable, interval=interval, cumulative=cumulative, rate=rate, step_type=step_type, on_gap=on_gap,
        clip_negative=clip_negative,
    )  # fmt: skip
    return _dispatch(
        source, variable, derivation, statistic="accum", search=search, max_workers=max_workers,
        with_locations=with_locations, names=names, longitudes=longitudes,
    )  # fmt: skip


def time_mean(
    source: Any,
    variable: str | Iterable[str] | None = None,
    *,
    interval: int | None = None,
    cumulative: bool = False,
    method: Literal["time", "midrange", "both"] = "time",
    extremes: tuple[str, str] | Iterable[tuple[str, str]] | None = None,
    on_gap: OnGap = "raise",
    search: Any = None,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> pa.Table:
    """
    Means over consecutive windows, as one table: ``with_derived(averaged(...), original="drop")`` collected.

    - Fields stored as averages (``step_type`` ``avg``: GFS fluxes and cloud cover ...): GFS stores 6 hour buckets of
      means (``6-9``, ``6-12``), so the mean over 9-12 h is ``(6 * avg(6-12) - 3 * avg(6-9)) / 3``.
    - Instantaneous fields of a named variable: the time mean by the trapezoidal rule (``2t`` -> ``avg_2t``).
    - ``method="midrange"``: ``(max + min) / 2`` of its max and min fields (``mx2t*`` / ``mn2t*``, ``tmax`` /
      ``tmin``) -> ``midrange_2t``; ``method="both"``: both.

    Parameters
    ----------
    {source}
    variable : str or iterable of str, optional
        The variables; by default every field whose ``step_type`` is ``avg``. In a table or Parquet dataset an
        instantaneous field is one whose ``startStep`` is its ``step``.
    method, extremes
        As for `gribtoarrow.averaged`: ``"time"`` (the default), ``"midrange"`` or ``"both"``.
    interval, cumulative, on_gap, search, max_workers, with_locations, names, longitudes
        As for `deaccumulate`; ``cumulative=True`` gives the mean from the start to each step.

    Examples
    --------
    >>> daily = gribtoarrow.time_mean("ecmwf.grib2", "2t", interval=24)                    # avg_2t
    >>> both = gribtoarrow.time_mean("ecmwf.grib2", "2t", interval=24, method="both")      # and midrange_2t
    """
    from ._derived import averaged

    derivation = averaged(
        variable, interval=interval, cumulative=cumulative, method=method, extremes=extremes, on_gap=on_gap
    )
    return _dispatch(
        source, variable, derivation, statistic="avg", search=search, max_workers=max_workers, with_locations=with_locations,
        names=names, longitudes=longitudes,
    )  # fmt: skip


def time_extremes(
    source: Any,
    variable: str | Iterable[str] | None = None,
    *,
    interval: int | None = None,
    cumulative: bool = False,
    statistic: Literal["max", "min"] | None = None,
    on_gap: OnGap = "raise",
    search: Any = None,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> pa.Table:
    """
    The maximum / minimum of max / min fields (``tmax``, ``tmin``, ``mx2t6`` ...) over longer windows, as one table:
    ``with_derived(combined_extremes(...), original="drop")`` collected.

    A max or min over a window can't be split into shorter windows, only combined: the maximum over 0-12 h is the
    maximum of the fields whose windows are inside 0-12 h and cover it. So ``interval=`` or ``cumulative=True`` is
    required.

    Parameters
    ----------
    {source}
    variable : str or iterable of str, optional
        The variables; by default every field whose ``step_type`` is ``max`` or ``min`` (each combined by its own).
    statistic : "max" or "min", optional
        Only fields of this statistic; required for a table source (a table does not store it).
    interval, cumulative, on_gap, search, max_workers, with_locations, names, longitudes
        As for `deaccumulate`.
    """

    derivation = _extremes(source, variable, interval, cumulative, statistic, on_gap)
    return _dispatch(
        source, variable, derivation, statistic=statistic or "max", search=search, max_workers=max_workers,
        with_locations=with_locations, names=names, longitudes=longitudes,
    )  # fmt: skip


def _extremes(
    source: Any, variable: Any, interval: int | None, cumulative: bool, statistic: Literal["max", "min"] | None,
    on_gap: OnGap,
) -> Any:
    from . import _parquet_windows
    from ._derived import combined_extremes

    derivation = combined_extremes(variable, interval=interval, cumulative=cumulative, statistic=statistic, on_gap=on_gap)
    if statistic is None and (_is_table(source) or _parquet_windows.parquet_files(source) is not None):
        raise ValueError(
            "a table or Parquet dataset does not store whether its fields are max or min: pass statistic='max' or 'min'"
        )
    return derivation


_FIELDS_DOC = """
    The tables come one window at a time, so the result needn't fit in memory: write them with
    ``pyarrow.parquet.ParquetWriter`` (or process them) as they come. What is held at once:

    - a Parquet dataset: the fields of the current window (each is read when needed and kept until its last use:
      two at a time for a run total);
    - readers: what ``reader.map`` decodes ahead (about ``2 x max_workers`` fields);
    - a table: the table you passed.

    A Parquet dataset or a table is planned when this is called, so a gap raises before anything is yielded. Readers
    are planned file by file: a step missing from a list of files (GFS f006 not given: 3-6 is missing) is only known
    once every file has been read, so it raises at the end (``on_gap="null"``: its null window comes last); the
    windows yielded before stay valid. The tables are in plan order (Parquet, table) or file order (readers), not
    sorted like the result of `{name}`."""


def deaccumulate_fields(
    source: Any,
    variable: str | Iterable[str] | None = None,
    *,
    interval: int | None = None,
    cumulative: bool = False,
    rate: bool = False,
    step_type: str | None = None,
    on_gap: OnGap = "raise",
    clip_negative: ClipNegative = "auto",
    search: Any = None,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> Iterator[pa.Table]:
    """
    `deaccumulate`, streamed: one table per window. The arguments are those of `deaccumulate`.
    {fields}

    Examples
    --------
    >>> with pq.ParquetWriter("tp_hourly.parquet", schema) as writer:   # schema: that of the first table
    ...     for table in gribtoarrow.deaccumulate_fields("tp_dataset/", "tp"):
    ...         writer.write_table(table)
    """
    from ._derived import deaccumulated

    derivation = deaccumulated(
        variable, interval=interval, cumulative=cumulative, rate=rate, step_type=step_type, on_gap=on_gap,
        clip_negative=clip_negative,
    )  # fmt: skip
    return _dispatch_fields(
        source, variable, derivation, statistic="accum", search=search, max_workers=max_workers,
        with_locations=with_locations, names=names, longitudes=longitudes,
    )  # fmt: skip


def time_mean_fields(
    source: Any,
    variable: str | Iterable[str] | None = None,
    *,
    interval: int | None = None,
    cumulative: bool = False,
    method: Literal["time", "midrange", "both"] = "time",
    extremes: tuple[str, str] | Iterable[tuple[str, str]] | None = None,
    on_gap: OnGap = "raise",
    search: Any = None,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> Iterator[pa.Table]:
    """
    `time_mean`, streamed: one table per window. The arguments are those of `time_mean`.
    {fields}
    """
    from ._derived import averaged

    derivation = averaged(
        variable, interval=interval, cumulative=cumulative, method=method, extremes=extremes, on_gap=on_gap
    )
    return _dispatch_fields(
        source, variable, derivation, statistic="avg", search=search, max_workers=max_workers, with_locations=with_locations,
        names=names, longitudes=longitudes,
    )  # fmt: skip


def _degree_days(
    variable: str, kind: Any, base: float, base_units: Any, method: Any, interval: int, on_gap: OnGap,
    extremes: tuple[str, str] | Iterable[tuple[str, str]] | None,
) -> Any:  # fmt: skip
    from ._derived import degree_days

    return degree_days(
        variable, kind=kind, base=base, base_units=base_units, method=method, interval=interval, on_gap=on_gap,
        extremes=extremes,
    )  # fmt: skip


def time_degree_days(
    source: Any,
    variable: str = "2t",
    *,
    kind: Literal["heating", "cooling", "both"] = "heating",
    base: float = 18.0,
    base_units: Literal["degC", "degF", "K"] = "degC",
    method: Literal["time", "midrange"] = "time",
    interval: int = 24,
    on_gap: OnGap = "raise",
    extremes: tuple[str, str] | Iterable[tuple[str, str]] | None = None,
    search: Any = None,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> pa.Table:
    """
    Heating / cooling degree days of the daily mean temperature, as one table:
    ``with_derived(degree_days(...), original="drop")`` collected.

    Each day (24 hours: ``interval=24`` of hourly steps) is ``max(0, base - T)`` (heating) or ``max(0, T - base)``
    (cooling) of its mean ``T``, in K days (a K day is a degC day; ``base_units="degF"`` gives degF days). The fields
    are named ``hdd_2t`` / ``cdd_2t`` (``kind="both"``: both, as two rows per point and day), ``parameterId`` null,
    ``step_type`` ``degree_days``. See `gribtoarrow.degree_days`.

    Parameters
    ----------
    {source}
    variable : str, default "2t"
        The temperature variable, in K. In a table or Parquet dataset it must be given as it is there.
    kind, base, base_units, method, interval, extremes
        As for `gribtoarrow.degree_days`.
    on_gap, search, max_workers, with_locations, names, longitudes
        As for `deaccumulate`.

    Examples
    --------
    >>> hdd = gribtoarrow.time_degree_days("ecmwf.grib2", "2t", kind="heating")                      # hdd_2t, base 18 degC
    >>> cdd = gribtoarrow.time_degree_days("gfs.grib2", kind="cooling", base=65, base_units="degF", method="midrange")
    """
    derivation = _degree_days(variable, kind, base, base_units, method, interval, on_gap, extremes)
    return _dispatch(
        source, variable, derivation, statistic="avg", search=search, max_workers=max_workers, with_locations=with_locations,
        names=names, longitudes=longitudes,
    )  # fmt: skip


def time_degree_days_fields(
    source: Any,
    variable: str = "2t",
    *,
    kind: Literal["heating", "cooling", "both"] = "heating",
    base: float = 18.0,
    base_units: Literal["degC", "degF", "K"] = "degC",
    method: Literal["time", "midrange"] = "time",
    interval: int = 24,
    on_gap: OnGap = "raise",
    extremes: tuple[str, str] | Iterable[tuple[str, str]] | None = None,
    search: Any = None,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> Iterator[pa.Table]:
    """
    `time_degree_days`, streamed: one table per window. The arguments are those of `time_degree_days`.
    {fields}
    """
    derivation = _degree_days(variable, kind, base, base_units, method, interval, on_gap, extremes)
    return _dispatch_fields(
        source, variable, derivation, statistic="avg", search=search, max_workers=max_workers, with_locations=with_locations,
        names=names, longitudes=longitudes,
    )  # fmt: skip


def time_extremes_fields(
    source: Any,
    variable: str | Iterable[str] | None = None,
    *,
    interval: int | None = None,
    cumulative: bool = False,
    statistic: Literal["max", "min"] | None = None,
    on_gap: OnGap = "raise",
    search: Any = None,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> Iterator[pa.Table]:
    """
    `time_extremes`, streamed: one table per window. The arguments are those of `time_extremes`.
    {fields}
    """
    derivation = _extremes(source, variable, interval, cumulative, statistic, on_gap)
    return _dispatch_fields(
        source, variable, derivation, statistic=statistic or "max", search=search, max_workers=max_workers,
        with_locations=with_locations, names=names, longitudes=longitudes,
    )  # fmt: skip


for _function, _table in (
    (deaccumulate_fields, "deaccumulate"), (time_mean_fields, "time_mean"), (time_extremes_fields, "time_extremes"),
    (time_degree_days_fields, "time_degree_days"),
):  # fmt: skip
    if _function.__doc__:
        _function.__doc__ = _function.__doc__.replace("{fields}", _FIELDS_DOC.replace("{name}", _table))
del _table

for _function in (deaccumulate, time_mean, time_extremes, time_degree_days):
    if _function.__doc__:
        _function.__doc__ = _function.__doc__.replace("{source}", _SOURCE_DOC).replace("{search}", _SEARCH_DOC)
del _function
