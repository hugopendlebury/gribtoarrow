"""A header-only summary of the contents of a GRIB file (or Zarr store): what parameters, levels, times and grids it
holds, and what looks odd about it. Nothing is decoded: only the metadata of each message is read.

`inventory` reads one `MessageRecord` per message; `summarize` / `summarize_reader` fold them into a `Summary`, which
prints as text (`str`), renders in notebooks (``_repr_html_``) and converts to Arrow tables (`Summary.to_tables`).
The diagnostics are independent ``_check_*`` functions of the records, listed in `_RULES`, so each can be tested alone.
This module imports the standard library and pyarrow only.
"""

from __future__ import annotations

import datetime
import html
import math
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Sequence
from dataclasses import asdict, dataclass, field
from typing import Any

import pyarrow as pa

__all__ = [
    "Diagnostic",
    "GridRow",
    "MessageRecord",
    "ParamRow",
    "Summary",
    "TimeSummary",
    "inventory",
    "summarize",
    "summarize_reader",
]

#: how many diagnostics `Summary.format` prints before "+N more"
MAX_DIAGNOSTIC_LINES = 10

#: GRIB code table 4.4 / 1-byte unit codes the files we meet use; other codes are shown as "unit N"
_STEP_UNITS = {0: "m", 1: "h", 2: "D", 10: "3h", 11: "6h", 12: "12h", 13: "s"}

# ---------------------------------------------------------------------------------------------------------------------
# the quantities that go by several names, and the accumulated ones with a rate counterpart
# ---------------------------------------------------------------------------------------------------------------------

#: Groups of ecCodes short names of one and the same quantity (the instantaneous, the time-mean and the common
#: alternative spellings). Verified against the short names present in the test files (2t, 10u, 10v, prmsl, avg_*).
_ALIASES: tuple[tuple[str, ...], ...] = (
    ("2t", "t2m", "avg_2t"),
    ("10u", "u10", "avg_10u"),
    ("10v", "v10", "avg_10v"),
    ("msl", "mslp", "prmsl", "mslet"),
)

#: accumulated short name -> the short names of its rate
_RATES: dict[str, tuple[str, ...]] = {
    "tp": ("tprate", "avg_tprate"),
    "cp": ("cprate", "avg_cprate"),
}


@dataclass(frozen=True)
class MessageRecord:
    """The identity of one message, from its header only. A missing key is None."""

    index: int = 0
    edition: int | None = None
    centre: str | None = None
    short_name: str | None = None
    name: str | None = None
    param_id: int | None = None
    units: str | None = None
    level_type: str | None = None
    level: float | None = None
    step: int | None = None
    start_step: int | None = None
    step_type: str | None = None
    step_units: int | None = None
    reference_time: datetime.datetime | None = None
    valid_time: datetime.datetime | None = None
    member: int | None = None
    grid_id: str | None = None
    grid_type: str | None = None
    ni: int | None = None
    nj: int | None = None
    lat_first: float | None = None
    lat_last: float | None = None
    lon_first: float | None = None
    lon_last: float | None = None
    di: float | None = None
    dj: float | None = None


@dataclass(frozen=True)
class Diagnostic:
    """Something worth knowing about the file. ``warning``: likely to make a result wrong or surprising; ``note``:
    information."""

    severity: str
    code: str
    message: str


@dataclass(frozen=True)
class ParamRow:
    """One parameter (short name) and where it occurs."""

    short_name: str
    name: str | None
    param_id: int | None
    units: str | None
    step_types: tuple[str, ...]
    level_types: tuple[str, ...]
    count: int
    grids: tuple[str, ...]


@dataclass(frozen=True)
class TimeSummary:
    reference_times: tuple[datetime.datetime, ...] = ()
    valid_first: datetime.datetime | None = None
    valid_last: datetime.datetime | None = None
    steps: tuple[int, ...] = ()
    step_units: tuple[str, ...] = ()
    members: tuple[int, ...] = ()


@dataclass(frozen=True)
class GridRow:
    label: str
    grid_id: str | None
    grid_type: str | None
    ni: int | None
    nj: int | None
    lat_first: float | None
    lat_last: float | None
    lon_first: float | None
    lon_last: float | None
    di: float | None
    dj: float | None
    count: int
    params: tuple[str, ...]


# ---------------------------------------------------------------------------------------------------------------------
# reading the headers
# ---------------------------------------------------------------------------------------------------------------------


def _safe(read: Callable[[], Any]) -> Any:
    try:
        return read()
    except Exception:
        return None


def _as_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value == int(value):
        return int(value)
    return None


def _as_float(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    value = float(value)
    return value if math.isfinite(value) else None


def _as_str(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None


def _record(index: int, f: Any) -> MessageRecord:
    """The record of one `Field`; the GRIB specific keys come from ``try_get_key`` when the field has it."""
    get_key = getattr(f, "try_get_key", None)

    def key(*names: str) -> Any:
        if get_key is None:
            return None
        for name in names:
            value = _safe(lambda name=name: get_key(name))
            if value is not None:
                return value
        return None

    points = _as_int(key("numberOfPoints"))
    ni = _as_int(key("Ni", "Nx"))
    nj = _as_int(key("Nj", "Ny"))
    if get_key is None:  # Zarr: the grid knows its shape
        shape = _safe(lambda: f._var.grid.shape)
        if isinstance(shape, tuple) and len(shape) == 2:
            nj, ni = int(shape[0]), int(shape[1])
    if ni is None and nj is None and points is not None:
        ni = points
    grid_id = _as_str(_safe(lambda: f.grid_id))
    return MessageRecord(
        index=index,
        edition=_as_int(key("edition")),
        centre=_as_str(key("centre")),
        short_name=_as_str(_safe(lambda: f.variable)),
        name=_as_str(key("name")),
        param_id=_as_int(key("paramId")),
        units=_as_str(_safe(lambda: f.units)),
        level_type=_as_str(_safe(lambda: f.level_type)),
        level=_as_float(_safe(lambda: f.level)),
        step=_as_int(_safe(lambda: f.step)),
        start_step=_as_int(_safe(lambda: f.start_step)),
        step_type=_as_str(_safe(lambda: f.step_type)),
        step_units=_as_int(key("stepUnits")),
        reference_time=_safe(lambda: f.reference_time),
        valid_time=_safe(lambda: f.valid_time),
        member=_as_int(_safe(lambda: f.member)),
        grid_id=grid_id,
        grid_type=_as_str(key("gridType")),
        ni=ni,
        nj=nj,
        lat_first=_as_float(key("latitudeOfFirstGridPointInDegrees")),
        lat_last=_as_float(key("latitudeOfLastGridPointInDegrees")),
        lon_first=_as_float(key("longitudeOfFirstGridPointInDegrees")),
        lon_last=_as_float(key("longitudeOfLastGridPointInDegrees")),
        di=_as_float(key("iDirectionIncrementInDegrees")),
        dj=_as_float(key("jDirectionIncrementInDegrees")),
    )


class TooManyMessages(Exception):
    """`inventory` found more messages than its ``limit``."""


def _fields(reader: Any) -> Iterable[Any]:
    """The fields of a reader which pass its ``where`` filters, without disturbing an iteration in progress where the
    reader can say so (`_summary_fields`); otherwise by iterating the reader."""
    source = getattr(reader, "_summary_fields", None)
    return source() if source is not None else reader


def inventory(reader: Any, *, limit: int | None = None) -> list[MessageRecord]:
    """One `MessageRecord` per message of the reader (those kept by ``where``), reading headers only.

    Raises `TooManyMessages` when ``limit`` is given and exceeded."""
    records: list[MessageRecord] = []
    for index, f in enumerate(_fields(reader)):
        if limit is not None and index >= limit:
            raise TooManyMessages(limit)
        records.append(_record(index, f))
    return records


# ---------------------------------------------------------------------------------------------------------------------
# the summary
# ---------------------------------------------------------------------------------------------------------------------


def _fmt_num(value: float | None) -> str:
    if value is None:
        return "?"
    if float(value).is_integer():
        return str(int(value))
    return f"{value:.6g}"


def _fmt_time(value: datetime.datetime | None) -> str:
    if value is None:
        return "?"
    return (
        value.strftime("%Y-%m-%d %H:%M")
        if (value.hour or value.minute)
        else value.strftime("%Y-%m-%d")
    )


def _truncate(items: Sequence[str], max_items: int) -> str:
    """``a, b, c ... z (N)`` when there are more than ``max_items``."""
    if len(items) <= max_items:
        return ", ".join(items)
    head = max(max_items - 1, 1)
    return f"{', '.join(items[:head])} ... {items[-1]} ({len(items)})"


def _sorted_numbers(values: Iterable[float | None]) -> list[float]:
    return sorted({v for v in values if v is not None})


def _unit_name(code: int) -> str:
    return _STEP_UNITS.get(code, f"unit {code}")


@dataclass(frozen=True)
class Summary:
    """What a GRIB file holds, from its headers. ``str(summary)`` is the text report (`format`)."""

    source: str
    n_messages: int
    editions: dict[int, int]
    centres: dict[str, int]
    parameters: list[ParamRow]
    levels: dict[str, list[float]]
    times: TimeSummary
    grids: list[GridRow]
    diagnostics: list[Diagnostic] = field(default_factory=list)
    #: the first line of the report; the readers set it ("GribReader('path')")
    title: str | None = None
    #: sections left out of the report (a Zarr store has no editions or centres)
    hide: frozenset[str] = frozenset()
    #: what a message is called in the report ("field" for Zarr)
    noun: str = "message"

    # ---- text ---------------------------------------------------------------------------------------------------

    def _count(self, n: int) -> str:
        return (
            f"{n} msg"
            if self.noun == "message"
            else f"{n} {self.noun}{'s' if n != 1 else ''}"
        )

    def _header(self) -> str:
        parts = [f"{self.n_messages} {self.noun}{'s' if self.n_messages != 1 else ''}"]
        if "editions" not in self.hide and self.editions:
            parts.append(
                "GRIB "
                + ", ".join(
                    f"{e} ({n})" if len(self.editions) > 1 else str(e)
                    for e, n in sorted(self.editions.items())
                )
            )
        if "centres" not in self.hide and self.centres:
            parts.append(
                "centre "
                + ", ".join(
                    f"{c} ({n})" if len(self.centres) > 1 else c
                    for c, n in sorted(self.centres.items())
                )
            )
        return f"{self.title or self.source}: " + ", ".join(parts)

    def _parameter_lines(self, max_items: int) -> list[str]:
        lines = []
        for p in self.parameters[: max_items * 2]:
            label = p.short_name
            if (
                p.name
                and p.name not in ("unknown", p.short_name)
                and "name" not in self.hide
            ):
                label += f"  {p.name}"
            extras = []
            if p.units and p.units != "unknown":
                extras.append(p.units)
            if p.step_types and p.step_types != ("instant",):
                extras.append("/".join(p.step_types))
            if p.level_types:
                extras.append("on " + ", ".join(p.level_types))
            extras.append(f"{self._count(p.count)}")
            lines.append(f"  {label} ({'; '.join(extras)})")
        if len(self.parameters) > max_items * 2:
            lines.append(
                f"  ... {len(self.parameters) - max_items * 2} more ({len(self.parameters)} parameters)"
            )
        return lines

    def _level_lines(self, max_items: int) -> list[str]:
        return [
            f"  {level_type}: {_truncate([_fmt_num(v) for v in values], max_items)}"
            if values
            else f"  {level_type}"
            for level_type, values in self.levels.items()
        ]

    def _time_lines(self, max_items: int) -> list[str]:
        t = self.times
        lines = []
        if t.reference_times:
            lines.append(
                f"  reference time: {_truncate([_fmt_time(x) for x in t.reference_times], max_items)}"
            )
        if t.valid_first is not None:
            span = (
                _fmt_time(t.valid_first)
                if t.valid_first == t.valid_last
                else f"{_fmt_time(t.valid_first)} .. {_fmt_time(t.valid_last)}"
            )
            lines.append(f"  valid time: {span}")
        if t.steps:
            unit = f" {'/'.join(t.step_units)}" if t.step_units else ""
            lines.append(
                f"  steps{unit}: {_truncate([str(s) for s in t.steps], max_items)}"
            )
        if t.members:
            lines.append(
                f"  members: {_truncate([str(m) for m in t.members], max_items)}"
            )
        return lines

    def _grid_lines(self, max_items: int) -> list[str]:
        lines = []
        for g in self.grids:
            size = (
                f"{g.ni} x {g.nj}"
                if g.ni is not None and g.nj is not None
                else (f"{g.ni} points" if g.ni is not None else "?")
            )
            text = f"  {g.label}: {(g.grid_type + ' ') if g.grid_type else ''}{size}"
            if g.lat_first is not None and g.lat_last is not None:
                text += f", lat {_fmt_num(g.lat_first)}..{_fmt_num(g.lat_last)}"
                if g.dj is not None:
                    text += f" (step {_fmt_num(g.dj)})"
            if g.lon_first is not None and g.lon_last is not None:
                text += f", lon {_fmt_num(g.lon_first)}..{_fmt_num(g.lon_last)}"
                if g.di is not None:
                    text += f" (step {_fmt_num(g.di)})"
            text += f", {self._count(g.count)}, {_truncate(list(g.params), max_items)}"
            lines.append(text)
        return lines

    def _diagnostic_lines(self) -> list[str]:
        shown = self.diagnostics[:MAX_DIAGNOSTIC_LINES]
        lines = [f"  {d.severity}: {d.message}" for d in shown]
        extra = len(self.diagnostics) - len(shown)
        if extra > 0:
            lines.append(f"  +{extra} more (see summary().diagnostics)")
        return lines

    def _sections(self, max_items: int) -> list[tuple[str, list[str]]]:
        sections = [
            ("Parameters", self._parameter_lines(max_items)),
            ("Levels", self._level_lines(max_items)),
            ("Times", self._time_lines(max_items)),
            ("Grids", self._grid_lines(max_items)),
            ("Diagnostics", self._diagnostic_lines()),
        ]
        return [
            (title, lines)
            for title, lines in sections
            if lines and title.lower() not in self.hide
        ]

    def format(self, max_items: int = 12) -> str:
        """The text report; lists longer than ``max_items`` are cut to ``a, b, c ... z (N)``."""
        out = [self._header()]
        for title, lines in self._sections(max_items):
            out.append(f"{title}:")
            out.extend(lines)
        return "\n".join(out)

    def __str__(self) -> str:
        return self.format()

    def __repr__(self) -> str:
        return self.format()

    def _repr_html_(self) -> str:
        esc = html.escape
        parts = [f"<div><b>{esc(self._header())}</b>"]
        for title, lines in self._sections(12):
            parts.append(
                f"<p style='margin:4px 0 0 0'><b>{esc(title)}</b></p><ul style='margin:0'>"
            )
            for line in lines:
                text = line.strip()
                if title == "Diagnostics" and text.startswith("warning:"):
                    parts.append(f"<li><b>{esc(text)}</b></li>")
                else:
                    parts.append(f"<li>{esc(text)}</li>")
            parts.append("</ul>")
        parts.append("</div>")
        return "".join(parts)

    # ---- data ---------------------------------------------------------------------------------------------------

    @property
    def warnings(self) -> list[Diagnostic]:
        return [d for d in self.diagnostics if d.severity == "warning"]

    def to_dict(self) -> dict[str, Any]:
        """A JSON-friendly dict (datetimes as ISO 8601 text)."""

        def plain(value: Any) -> Any:
            if isinstance(value, datetime.datetime):
                return value.isoformat()
            if isinstance(value, dict):
                return {str(k): plain(v) for k, v in value.items()}
            if isinstance(value, (list, tuple, set, frozenset)):
                return [plain(v) for v in value]
            return value

        data = asdict(self)
        data.pop("hide", None)
        data.pop("noun", None)
        return plain(data)

    def to_tables(self) -> dict[str, pa.Table]:
        """The summary as Arrow tables: ``parameters``, ``levels``, ``grids`` and ``diagnostics``."""
        parameters = pa.Table.from_pylist(
            [
                {
                    "short_name": p.short_name,
                    "name": p.name,
                    "param_id": p.param_id,
                    "units": p.units,
                    "step_types": list(p.step_types),
                    "level_types": list(p.level_types),
                    "count": p.count,
                    "grids": list(p.grids),
                }
                for p in self.parameters
            ],
            schema=pa.schema(
                [
                    ("short_name", pa.string()),
                    ("name", pa.string()),
                    ("param_id", pa.int64()),
                    ("units", pa.string()),
                    ("step_types", pa.list_(pa.string())),
                    ("level_types", pa.list_(pa.string())),
                    ("count", pa.int64()),
                    ("grids", pa.list_(pa.string())),
                ]
            ),
        )
        levels = pa.Table.from_pylist(
            [
                {"level_type": t, "level": v}
                for t, values in self.levels.items()
                for v in values
            ],
            schema=pa.schema([("level_type", pa.string()), ("level", pa.float64())]),
        )
        grids = pa.Table.from_pylist(
            [{**asdict(g), "params": list(g.params)} for g in self.grids],
            schema=pa.schema(
                [
                    ("label", pa.string()),
                    ("grid_id", pa.string()),
                    ("grid_type", pa.string()),
                    ("ni", pa.int64()),
                    ("nj", pa.int64()),
                    ("lat_first", pa.float64()),
                    ("lat_last", pa.float64()),
                    ("lon_first", pa.float64()),
                    ("lon_last", pa.float64()),
                    ("di", pa.float64()),
                    ("dj", pa.float64()),
                    ("count", pa.int64()),
                    ("params", pa.list_(pa.string())),
                ]
            ),
        )
        diagnostics = pa.Table.from_pylist(
            [asdict(d) for d in self.diagnostics],
            schema=pa.schema(
                [
                    ("severity", pa.string()),
                    ("code", pa.string()),
                    ("message", pa.string()),
                ]
            ),
        )
        return {
            "parameters": parameters,
            "levels": levels,
            "grids": grids,
            "diagnostics": diagnostics,
        }


# ---------------------------------------------------------------------------------------------------------------------
# diagnostics: each rule takes the records and the grid label of each grid key, and returns diagnostics
# ---------------------------------------------------------------------------------------------------------------------

_Labels = dict["str | None", str]


def _name(r: MessageRecord) -> str:
    return r.short_name or "unknown"


def _grid_key(r: MessageRecord) -> str | None:
    if r.grid_id:
        return r.grid_id
    if r.grid_type is None and r.ni is None and r.nj is None:
        return None
    return f"{r.grid_type}/{r.ni}x{r.nj}/{r.lat_first},{r.lat_last},{r.lon_first},{r.lon_last}"


def _check_mixed_editions(
    records: Sequence[MessageRecord], labels: _Labels
) -> list[Diagnostic]:
    counts = Counter(r.edition for r in records if r.edition is not None)
    if len(counts) < 2:
        return []
    detail = ", ".join(f"GRIB{e}: {n}" for e, n in sorted(counts.items()))
    return [
        Diagnostic(
            "warning",
            "mixed_editions",
            f"messages of different GRIB editions ({detail}); keys and names can differ between them",
        )
    ]


def _check_multiple_grids(
    records: Sequence[MessageRecord], labels: _Labels
) -> list[Diagnostic]:
    by_grid: dict[str, list[str]] = defaultdict(list)
    for r in records:
        key = _grid_key(r)
        if key is not None and _name(r) not in by_grid[labels[key]]:
            by_grid[labels[key]].append(_name(r))
    if len(by_grid) < 2:
        return []
    detail = "; ".join(
        f"{label}: {', '.join(names)}" for label, names in by_grid.items()
    )
    return [
        Diagnostic(
            "warning",
            "multiple_grids",
            f"{len(by_grid)} different grids ({detail}); their rows do not share coordinates",
        )
    ]


def _check_mixed_centres(
    records: Sequence[MessageRecord], labels: _Labels
) -> list[Diagnostic]:
    counts = Counter(r.centre for r in records if r.centre)
    if len(counts) < 2:
        return []
    detail = ", ".join(f"{c}: {n}" for c, n in sorted(counts.items()))
    return [
        Diagnostic(
            "warning", "mixed_centres", f"messages from different centres ({detail})"
        )
    ]


def _check_mixed_step_units(
    records: Sequence[MessageRecord], labels: _Labels
) -> list[Diagnostic]:
    counts = Counter(r.step_units for r in records if r.step_units is not None)
    if len(counts) < 2:
        return []
    detail = ", ".join(f"{_unit_name(u)}: {n}" for u, n in sorted(counts.items()))
    return [
        Diagnostic(
            "warning",
            "mixed_step_units",
            f"steps are in different units ({detail}); compare valid_time, not step",
        )
    ]


def _check_duplicate_messages(
    records: Sequence[MessageRecord], labels: _Labels
) -> list[Diagnostic]:
    seen: Counter[tuple[Any, ...]] = Counter()
    for r in records:
        seen[
            (
                r.short_name,
                r.param_id,
                r.level_type,
                r.level,
                r.step,
                r.start_step,
                r.step_type,
                r.reference_time,
                r.valid_time,
                r.member,
                _grid_key(r),
            )
        ] += 1
    duplicated = [(k, n) for k, n in seen.items() if n > 1]
    if not duplicated:
        return []
    extra = sum(n - 1 for _, n in duplicated)
    key = duplicated[0][0]
    example = f"{key[0] or 'unknown'} level {_fmt_num(key[3])} step {key[4]}"
    return [
        Diagnostic(
            "warning",
            "duplicate_messages",
            f"{extra} message(s) repeat the identity of another (e.g. {example}); the later ones may overwrite or double count",
        )
    ]


def _check_unnamed_parameters(
    records: Sequence[MessageRecord], labels: _Labels
) -> list[Diagnostic]:
    unnamed = [r for r in records if _name(r) == "unknown"]
    if not unnamed:
        return []
    ids = sorted({r.param_id for r in unnamed if r.param_id is not None})
    detail = (
        f" (paramId {', '.join(str(i) for i in ids[:6])}{' ...' if len(ids) > 6 else ''})"
        if ids
        else ""
    )
    return [
        Diagnostic(
            "warning",
            "unnamed_parameters",
            f"{len(unnamed)} message(s) have no short name{detail}; select them by paramId",
        )
    ]


def _check_accumulated_and_rate(
    records: Sequence[MessageRecord], labels: _Labels
) -> list[Diagnostic]:
    names = {_name(r) for r in records}
    out = []
    for accumulated, rates in _RATES.items():
        present = [rate for rate in rates if rate in names]
        if accumulated in names and present:
            out.append(
                Diagnostic(
                    "warning",
                    "accumulated_and_rate",
                    f"{accumulated} (accumulated) and its rate {', '.join(present)} are both present; do not add them together",
                )
            )
    return out


def _check_naming_aliases(
    records: Sequence[MessageRecord], labels: _Labels
) -> list[Diagnostic]:
    names = {_name(r) for r in records}
    out = []
    for group in _ALIASES:
        present = [n for n in group if n in names]
        if len(present) > 1:
            out.append(
                Diagnostic(
                    "note",
                    "naming_aliases",
                    f"{' / '.join(present)} may be the same quantity under different names",
                )
            )
    return out


def _check_accumulated_only(
    records: Sequence[MessageRecord], labels: _Labels
) -> list[Diagnostic]:
    names = {_name(r) for r in records}
    accumulated = sorted(
        {
            _name(r)
            for r in records
            if r.step_type == "accum"
            and not any(rate in names for rate in _RATES.get(_name(r), ()))
        }
    )
    if not accumulated:
        return []
    return [
        Diagnostic(
            "note",
            "accumulated_only",
            f"{', '.join(accumulated)} {'is' if len(accumulated) == 1 else 'are'} accumulated since the start of the window; "
            "gribtoarrow.deaccumulated() gives the amount per interval (rate=True a rate)",
        )
    ]


def _check_missing_steps(
    records: Sequence[MessageRecord], labels: _Labels
) -> list[Diagnostic]:
    series: dict[tuple[Any, ...], set[int]] = defaultdict(set)
    for r in records:
        if r.step is not None:
            series[
                (
                    r.short_name,
                    r.level_type,
                    r.level,
                    r.member,
                    r.step_type,
                    _grid_key(r),
                    r.reference_time,
                )
            ].add(r.step)
    uneven = []
    for key, steps in series.items():
        ordered = sorted(steps)
        if (
            len(ordered) >= 3
            and len({b - a for a, b in zip(ordered, ordered[1:], strict=False)}) > 1
        ):
            uneven.append((key[0] or "unknown", ordered))
    if not uneven:
        return []
    name, steps = uneven[0]
    return [
        Diagnostic(
            "note",
            "missing_steps",
            f"{len(uneven)} series have uneven step spacing, e.g. {name}: {_truncate([str(s) for s in steps], 8)}",
        )
    ]


def _check_ragged_parameters(
    records: Sequence[MessageRecord], labels: _Labels
) -> list[Diagnostic]:
    coverage: dict[str, set[tuple[Any, ...]]] = defaultdict(set)
    for r in records:
        coverage[_name(r)].add(
            (r.level_type, r.level, r.step, r.member, r.reference_time)
        )
    if len(coverage) < 2:
        return []
    union = set().union(*coverage.values())
    short = sorted(name for name, cells in coverage.items() if len(cells) < len(union))
    if not short or len(short) == len(coverage):
        return []  # all alike, or no common level / step grid to compare against
    return [
        Diagnostic(
            "note",
            "ragged_parameters",
            f"parameters do not cover the same levels / steps / members: {_truncate([f'{n} {len(coverage[n])}/{len(union)}' for n in short], 6)}",
        )
    ]


def _check_mixed_step_types(
    records: Sequence[MessageRecord], labels: _Labels
) -> list[Diagnostic]:
    types: dict[str, set[str]] = defaultdict(set)
    for r in records:
        if r.step_type:
            types[_name(r)].add(r.step_type)
    mixed = {n: sorted(t) for n, t in types.items() if len(t) > 1}
    if not mixed:
        return []
    detail = "; ".join(f"{n}: {', '.join(t)}" for n, t in sorted(mixed.items())[:4])
    return [
        Diagnostic(
            "note",
            "mixed_step_types",
            f"the same parameter has several step types ({detail})",
        )
    ]


def _check_mixed_reference_times(
    records: Sequence[MessageRecord], labels: _Labels
) -> list[Diagnostic]:
    times = sorted({r.reference_time for r in records if r.reference_time is not None})
    if len(times) < 2:
        return []
    return [
        Diagnostic(
            "note",
            "mixed_reference_times",
            f"{len(times)} reference times ({_truncate([_fmt_time(t) for t in times], 4)}): several runs in one file",
        )
    ]


_RULES: list[Callable[[Sequence[MessageRecord], _Labels], list[Diagnostic]]] = [
    _check_mixed_editions,
    _check_multiple_grids,
    _check_mixed_centres,
    _check_mixed_step_units,
    _check_duplicate_messages,
    _check_unnamed_parameters,
    _check_accumulated_and_rate,
    _check_naming_aliases,
    _check_accumulated_only,
    _check_missing_steps,
    _check_ragged_parameters,
    _check_mixed_step_types,
    _check_mixed_reference_times,
]


# ---------------------------------------------------------------------------------------------------------------------
# folding the records
# ---------------------------------------------------------------------------------------------------------------------


def _grid_rows(records: Sequence[MessageRecord]) -> tuple[list[GridRow], _Labels]:
    first: dict[str, MessageRecord] = {}
    counts: Counter[str] = Counter()
    params: dict[str, list[str]] = defaultdict(list)
    for r in records:
        key = _grid_key(r)
        if key is None:
            continue
        first.setdefault(key, r)
        counts[key] += 1
        if _name(r) not in params[key]:
            params[key].append(_name(r))
    labels: _Labels = {key: f"G{i}" for i, key in enumerate(first, start=1)}
    rows = [
        GridRow(
            labels[key],
            r.grid_id,
            r.grid_type,
            r.ni,
            r.nj,
            r.lat_first,
            r.lat_last,
            r.lon_first,
            r.lon_last,
            r.di,
            r.dj,
            counts[key],
            tuple(params[key]),
        )
        for key, r in first.items()
    ]
    return rows, labels


def summarize(
    source: str,
    records: Sequence[MessageRecord],
    *,
    title: str | None = None,
    hide: Iterable[str] = (),
    noun: str = "message",
) -> Summary:
    """Folds the records of ``source`` into a `Summary` and runs the diagnostics."""
    records = list(records)
    grids, labels = _grid_rows(records)

    by_param: dict[str, list[MessageRecord]] = {}
    for r in records:
        by_param.setdefault(_name(r), []).append(r)
    parameters = []
    for name, rs in sorted(
        by_param.items(), key=lambda item: (item[0] == "unknown", item[0])
    ):
        parameters.append(
            ParamRow(
                short_name=name,
                name=next((r.name for r in rs if r.name), None),
                param_id=next((r.param_id for r in rs if r.param_id is not None), None),
                units=next((r.units for r in rs if r.units), None),
                step_types=tuple(sorted({r.step_type for r in rs if r.step_type})),
                level_types=tuple(sorted({r.level_type for r in rs if r.level_type})),
                count=len(rs),
                grids=tuple(
                    dict.fromkeys(
                        labels[k] for r in rs if (k := _grid_key(r)) is not None
                    )
                ),
            )
        )

    levels: dict[str, list[float]] = {}
    for r in records:
        if r.level_type:
            levels.setdefault(r.level_type, [])
    for level_type in levels:
        levels[level_type] = _sorted_numbers(
            r.level for r in records if r.level_type == level_type
        )

    valid = [r.valid_time for r in records if r.valid_time is not None]
    times = TimeSummary(
        reference_times=tuple(
            sorted({r.reference_time for r in records if r.reference_time is not None})
        ),
        valid_first=min(valid) if valid else None,
        valid_last=max(valid) if valid else None,
        steps=tuple(sorted({r.step for r in records if r.step is not None})),
        step_units=tuple(
            _unit_name(u)
            for u in sorted({r.step_units for r in records if r.step_units is not None})
        ),
        members=tuple(sorted({r.member for r in records if r.member is not None})),
    )

    diagnostics: list[Diagnostic] = []
    for rule in _RULES:
        diagnostics.extend(rule(records, labels))
    diagnostics.sort(key=lambda d: d.severity != "warning")  # stable: warnings first

    return Summary(
        source=source,
        n_messages=len(records),
        editions=dict(
            sorted(Counter(r.edition for r in records if r.edition is not None).items())
        ),
        centres=dict(sorted(Counter(r.centre for r in records if r.centre).items())),
        parameters=parameters,
        levels=levels,
        times=times,
        grids=grids,
        diagnostics=diagnostics,
        title=title,
        hide=frozenset(hide),
        noun=noun,
    )


def summarize_reader(reader: Any, *, limit: int | None = None) -> Summary:
    """The `Summary` of a reader's messages (those kept by its ``where``)."""
    source = _safe(lambda: reader._source_name()) or type(reader).__name__
    title = _safe(lambda: reader._summary_title())
    hide = getattr(reader, "_summary_hide", ())
    noun = getattr(reader, "_summary_noun", "message")
    return summarize(
        source, inventory(reader, limit=limit), title=title, hide=hide, noun=noun
    )
