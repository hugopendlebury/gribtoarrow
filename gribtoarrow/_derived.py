"""
Derived fields on a reader (#23): ``reader.with_derived(deaccumulated("tp"), ...)``.

The reader yields, next to the messages it reads, *derived fields*: the amount of an accumulated variable over each
window (``deaccumulated``), the time-weighted mean of an averaged one (``averaged``), or the max / min of max / min
fields over longer windows (``combined_extremes``). A derived field implements `Field`, so iteration, `map`,
`to_table`, `to_parquet`, locations, shapes and conversions all work on it.

Everything streams:

1. When iteration starts, the headers of the reader are walked with random access (``messageAt``), which decodes
   nothing and leaves the iteration alone. Fields a window needs but this file lacks (GFS and HRRR publish one file per
   step) are looked for in the same directory: files starting with ``GRIB`` whose first message is of the same run
   and centre are scanned too (their headers are cached by path, size and modification time). The plan of
   `gribtoarrow._windows` then gives every window that **ends in this reader** as a weighted sum of fields located by
   byte offset. Gaps and ambiguous windows raise here, before anything is yielded.
2. Iteration goes on in file order. After the message a window ends on, its derived field is yielded. It holds only
   its recipe: its ``get_data*()`` decode the inputs then (in the thread calling it, so `map` decodes derived fields
   in parallel), and nothing is kept between fields.
"""

from __future__ import annotations

import collections
import dataclasses
import datetime
import glob
import math
import os
import re
import threading
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

import pyarrow as pa
import pyarrow.compute as _pc

from . import _windows
from ._windows import _UNIT_HOURS, ClipNegative, OnGap, _Field, _Output

if TYPE_CHECKING:
    from ._longitudes import Longitudes
    from ._names import ColumnNames

#: pyarrow.compute functions are generated at import time, which the type checkers can not see
pc: Any = _pc

Original = Literal["retain", "drop"]
Method = Literal["time", "midrange", "both"]
_Method = Literal["time", "midrange", "both", "extremes", "accum"]
Search = Literal["directory", "file"] | str | os.PathLike[str] | Iterable[str | os.PathLike[str]]
ZarrWindow = Literal["since_start", "per_step"] | str


# ---------------------------------------------------------------------------------------------------------------------
# Specifications


@dataclass(frozen=True)
class Derivation:
    """What to derive: made by `deaccumulated`, `averaged` and `combined_extremes`; passed to ``with_derived``."""

    statistics: tuple[str, ...]
    variables: frozenset[str] | None
    interval: int | None = None
    cumulative: bool = False
    rate: bool = False
    step_type: str | None = None
    on_gap: OnGap = "raise"
    clip_negative: ClipNegative = "auto"
    short_name: str | None = None
    param_id: int | None = None
    units: str | None = None
    window: ZarrWindow | None = None
    method: _Method = "accum"
    #: midrange: (variable, max variable, min variable) of each pair
    extremes: tuple[tuple[str, str, str], ...] = ()
    #: degree days: the transform of the daily mean (kind "both" is split by ``expand``)
    degree: _windows.Degree | None = None

    @property
    def midrange(self) -> bool:
        return self.method == "midrange"

    def selects(self, variable: str, step_type: str | None) -> bool:
        if self.midrange:
            return any(variable in (high, low) for _, high, low in self.extremes)
        if self.variables is not None and variable not in self.variables:
            return False
        if step_type is None and self.window is not None and self.variables is not None:
            return True  # a Zarr store which does not say: the caller named the variable and how it accumulates
        if self.step_type is not None:
            return step_type == self.step_type
        return step_type in self.statistics

    def statistic_of(self, step_type: str | None) -> str:
        return self.statistics[0] if self.step_type is not None or step_type not in self.statistics else step_type

    def role(self, variable: str, step_type: str | None) -> tuple[str, str]:
        """The variable and statistic a selected field is planned under: a midrange plans the max and min fields of a
        pair under the instantaneous variable (``tmax`` is ``2t``, max)."""
        for base, high, low in self.extremes:
            if variable == high:
                return base, "max"
            if variable == low:
                return base, "min"
        return variable, self.statistic_of(step_type)

    def table_roles(self) -> dict[str, tuple[str, str]]:
        """``role`` of the variables of a table or Parquet source, which stores no step type: accumulated, averaged
        (an instantaneous field there has ``startStep == step``), max or min as the derivation says."""
        if self.midrange:
            return {name: self.role(name, None) for _, high, low in self.extremes for name in (high, low)}
        return {name: (name, self.statistics[0]) for name in self.variables or ()}

    def expand(self) -> tuple[Derivation, ...]:
        """``method="both"`` is a time mean and a midrange."""
        if self.degree is not None and self.degree.kind == "both":
            return tuple(
                dataclasses.replace(self, degree=dataclasses.replace(self.degree, kind=kind))
                for kind in ("heating", "cooling")
            )
        if self.method != "both":
            return (self,)
        return (_time_mean(self), _midrange(self))
    @property
    def renames(self) -> bool:
        return self.short_name is not None or self.param_id is not None or self.units is not None


def _variables(variable: str | Iterable[str] | None) -> frozenset[str] | None:
    return None if variable is None else frozenset({variable} if isinstance(variable, str) else variable)


def _check(interval: int | None, on_gap: str, window: str | None) -> None:
    if interval is not None and (not isinstance(interval, int) or isinstance(interval, bool) or interval < 1):
        raise ValueError(f"interval must be a positive whole number of steps, not {interval!r}")
    _windows._check_on_gap(on_gap)
    if window is not None and window not in ("since_start", "per_step") and not _bucket_hours(window):
        raise ValueError(f"window must be 'since_start', 'per_step' or 'buckets:N', not {window!r}")


def _bucket_hours(window: str) -> int | None:
    if window.startswith("buckets:") and window[8:].isdigit() and int(window[8:]) > 0:
        return int(window[8:])
    return None


def deaccumulated(
    variable: str | Iterable[str] | None = None,
    *,
    interval: int | None = None,
    cumulative: bool = False,
    rate: bool = False,
    step_type: str | None = None,
    on_gap: OnGap = "raise",
    clip_negative: ClipNegative = "auto",
    short_name: str | None = None,
    param_id: int | None = None,
    units: str | None = None,
    window: ZarrWindow | None = None,
) -> Derivation:
    """
    Derived fields holding the amount of accumulated variables (precipitation, radiation ...) in each window, for
    ``reader.with_derived``.

    ECMWF accumulates from the start of the run (``0-1, 0-2 ...``), GFS in 6 hour buckets (``0-3, 0-6, 6-9, 6-12``),
    HRRR has both: the amount between consecutive steps is computed from whatever the source stores, never across a
    missing step.

    Parameters
    ----------
    variable : str or iterable of str, optional
        The variables (``shortName``); by default every field whose ``step_type`` is ``accum``.
    interval : int, optional
        Windows of this many steps (e.g. 1 for hourly, 6), aligned on the first window's start. By default the finest
        windows the source gives (consecutive steps).
    cumulative : bool, default False
        Totals from the start (of the first window) instead: run totals from GFS buckets.
    rate : bool, default False
        Divide by the window length: the time-mean rate. For the common accumulations this is ecCodes' parameter for
        it, in its units (``tp`` -> ``avg_tprate``, 235055, in kg m**-2 s**-1; ``ssrd`` -> ``avg_sdswrf`` in
        W m**-2; see ``gribtoarrow/_rates.py``); for others, the source's units per hour, under its own name.
    step_type : str, optional
        Select the fields by this step type instead of ``accum``. ``"instant"`` handles files storing run totals as
        instantaneous fields: they are taken as accumulated from the start of the run.
    on_gap : "raise", "null" or "skip", default "raise"
        A window which can't be computed (a missing step): raise when iteration starts, listing them, or yield it with
        null values, or leave it out.
    clip_negative : "auto", True or False, default "auto"
        Set negative amounts (packing noise) to 0: ``auto`` for variables which can't be negative (``tp``, ``cp``,
        ``sf``, ``ssrd`` ...; not fluxes such as ``slhf``), or always / never.
    short_name, param_id, units : optional
        The ``shortName``, ``parameterId`` and ``units`` of the derived fields. By default those of the source: a
        de-accumulated ``tp`` is still ``tp``, over its window (``startStep`` .. ``step``). With ``rate=True``, the
        rate's (see ``rate``). They rename the fields; the values are not converted.
    window : "since_start", "per_step" or "buckets:N", optional
        Zarr only, when the store does not record where a window starts (``GRIB_startStep``): accumulated from the
        start of the run, over the previous step, or in buckets of N hours.
    """
    _check(interval, on_gap, window)
    return Derivation(
        ("accum",), _variables(variable), interval, cumulative, rate, step_type, on_gap, clip_negative, short_name,
        param_id, units, window,
    )


def averaged(
    variable: str | Iterable[str] | None = None,
    *,
    interval: int | None = None,
    cumulative: bool = False,
    method: Method = "time",
    extremes: tuple[str, str] | Iterable[tuple[str, str]] | None = None,
    on_gap: OnGap = "raise",
    short_name: str | None = None,
    param_id: int | None = None,
    units: str | None = None,
    window: ZarrWindow | None = None,
) -> Derivation:
    """
    Derived fields holding the mean of variables over each window, for ``reader.with_derived``.

    Parameters
    ----------
    variable : str or iterable of str, optional
        The variables (``shortName``); by default every field whose ``step_type`` is ``avg``. Required for
        ``method="midrange"`` and to average instantaneous fields.
    interval, cumulative
        As for `deaccumulated`: windows of ``interval`` steps (``interval=24``: daily means of an hourly ``2t`` from
        a 00 UTC run, UTC days), or from the start to each step. By default the windows between consecutive steps.
    method : "time", "midrange" or "both", default "time"
        ``"time"``: the time-weighted mean.

        - Fields stored as averages (``step_type`` ``avg``: GFS fluxes and cloud cover ...) are combined like
          `deaccumulated` on ``mean * window length``: the GFS mean over 9-12 h is ``(6 * avg(6-12) - 3 * avg(6-9))
          / 3``.
        - Instantaneous fields of a named variable (``2t`` every hour) are averaged by the trapezoidal rule: each
          time between two steps counts the mean of their values, so uneven steps (hourly, then 3 hourly) weigh by
          the time they cover. A window needs a field at its start and at its end; a missing step inside it is
          bridged linearly. The result is ecCodes' time-mean parameter where there is one (``2t`` -> ``avg_2t``,
          228004; see ``gribtoarrow/_means.py``), in the same units, ``step_type`` ``avg``.

        ``"midrange"``: ``(max + min) / 2`` of the variable's max and min fields over each window (for ``2t``: ECMWF
        ``mx2t*`` / ``mn2t*``, NCEP ``tmax`` / ``tmin``), each combined as by `combined_extremes`. The convention of
        many climate records and of degree days, and the only mean a source holding only max / min fields gives;
        it is not the time mean (by how much depends on the shape of the day). Named ``midrange_<variable>``
        (``midrange_2t``), in the units of the source, ``step_type`` ``midrange``; no ecCodes parameter is this, so
        ``parameterId`` is null.

        ``"both"``: both, as two derived fields per window (told apart by their ``shortName``).
    extremes : (max, min) or iterable of them, optional
        The max and min variables of a midrange, for a variable not built in (one variable only).
    on_gap, short_name, param_id, units, window
        As for `deaccumulated`.
    """
    _check(interval, on_gap, window)
    if method not in ("time", "midrange", "both"):
        raise ValueError(f"method must be 'time', 'midrange' or 'both', not {method!r}")
    names = _variables(variable)
    pairs = _pairs(names, extremes) if method != "time" else ()
    statistics = ("avg", "instant") if names is not None else ("avg",)
    derivation = Derivation(
        statistics, names, interval, cumulative, False, None, on_gap, False, short_name, param_id, units, window,
        method, pairs,
    )  # fmt: skip
    return _midrange(derivation) if method == "midrange" else derivation


#: base_units -> (the base in K as a function of the base, the factor of the result, its units)
_BASE_UNITS: dict[str, tuple[Callable[[float], float], float, str]] = {
    "degC": (lambda b: b + 273.15, 1.0, "K day"),
    "degF": (lambda b: (b - 32.0) * 5.0 / 9.0 + 273.15, 1.8, "degF day"),
    "K": (lambda b: b, 1.0, "K day"),
}


def degree_days(
    variable: str = "2t",
    *,
    kind: Literal["heating", "cooling", "both"] = "heating",
    base: float = 18.0,
    base_units: Literal["degC", "degF", "K"] = "degC",
    method: Literal["time", "midrange"] = "time",
    interval: int = 24,
    on_gap: OnGap = "raise",
    extremes: tuple[str, str] | Iterable[tuple[str, str]] | None = None,
    short_name: str | None = None,
    param_id: int | None = None,
    units: str | None = None,
) -> Derivation:
    """
    Derived fields holding the heating or cooling degree days of the daily mean temperature, for
    ``reader.with_derived``.

    For each day (a window of exactly 24 hours: ``interval=24`` of hourly steps, UTC days for a 00 UTC run) the daily
    mean ``T`` is taken as `averaged` does, and the value is ``max(0, base - T)`` for ``kind="heating"`` or
    ``max(0, T - base)`` for ``"cooling"``, times the length of the window in days (1). ``"both"`` gives both, as two
    derived fields per day (told apart by their ``shortName``). Degree days of a longer period are the sum of those of
    its days: they are not those of its mean.

    Parameters
    ----------
    variable : str, default "2t"
        The temperature variable. Its source fields must be in K (a reader checks the units; a table or Parquet
        dataset has no units, so it is taken as K).
    kind : "heating", "cooling" or "both"
    base : float, default 18.0
        The base temperature, in ``base_units``. Common: 18 degC (Eurostat), 65 degF (NOAA).
    base_units : "degC", "degF" or "K", default "degC"
        The temperature is compared in K: the base is converted. For ``"degF"`` the result is multiplied by 9/5, so it
        is in degF days. A K day equals a degC day.
    method : "time" or "midrange", default "time"
        The daily mean: the time mean of the instantaneous fields (``2t``) or ``(max + min) / 2`` of the day's max
        and min fields (``mx2t*`` / ``mn2t*``, ``tmax`` / ``tmin``; the NOAA convention), as for `averaged`.
    interval : int, default 24
        Steps per window; must make 24 hours (checked when planning).
    extremes, on_gap
        As for `averaged`.
    short_name, param_id, units
        As for `deaccumulated`. By default the fields are named ``hdd_<variable>`` / ``cdd_<variable>`` (``hdd_2t``;
        no ecCodes parameter is a degree day, so ``parameterId`` is null), ``step_type`` ``degree_days``, and
        ``units`` ``K day`` (``degF day`` for ``base_units="degF"``).
    """
    if not isinstance(variable, str):
        raise TypeError(f"degree_days takes the name of one variable, not {variable!r}")
    if kind not in ("heating", "cooling", "both"):
        raise ValueError(f"kind must be 'heating', 'cooling' or 'both', not {kind!r}")
    if base_units not in _BASE_UNITS:
        raise ValueError(f"base_units must be 'degC', 'degF' or 'K', not {base_units!r}")
    if isinstance(base, bool) or not isinstance(base, (int, float)) or not math.isfinite(base):
        raise ValueError(f"base must be a finite number, not {base!r}")
    if method not in ("time", "midrange"):
        raise ValueError(f"method must be 'time' or 'midrange', not {method!r}")
    if interval is None:
        raise ValueError("degree days are of daily means: pass interval=24 (hourly steps)")
    if kind == "both" and short_name is not None:
        raise ValueError("short_name= would name the heating and cooling fields alike: give a kind, not 'both'")
    to_kelvin, scale, label = _BASE_UNITS[base_units]
    kelvin = to_kelvin(float(base))
    derivation = averaged(
        variable, interval=interval, method=method, extremes=extremes, on_gap=on_gap, short_name=short_name,
        param_id=param_id, units=units,
    )  # fmt: skip
    return dataclasses.replace(derivation, degree=_windows.Degree(kind, kelvin, scale, label))


def _pairs(
    names: frozenset[str] | None, extremes: tuple[str, str] | Iterable[tuple[str, str]] | None
) -> tuple[tuple[str, str, str], ...]:
    """(variable, max, min) of the midranges of ``names``."""
    from . import _means

    if not names:
        raise ValueError("a midrange needs the variable: averaged('2t', method='midrange')")
    if extremes is not None:
        listed = list(extremes)
        given = [tuple(listed)] if len(listed) == 2 and all(isinstance(e, str) for e in listed) else listed
        if len(names) != 1:
            raise ValueError("extremes= gives the max and min variables of one variable: name only one")
        if not given or any(
            not isinstance(pair, (tuple, list)) or len(pair) != 2 or not all(isinstance(v, str) for v in pair)
            for pair in given
        ):
            raise ValueError(f"extremes must be a (max, min) pair of variable names or a list of them, not {extremes!r}")
        (name,) = names
        return tuple((name, str(pair[0]), str(pair[1])) for pair in given)  # type: ignore[index]
    pairs: list[tuple[str, str, str]] = []
    for name in sorted(names):
        known = _means.EXTREMES.get(name)
        if known is None:
            raise ValueError(
                f"no max / min variables of {name!r} are built in (only {', '.join(sorted(_means.EXTREMES))}): pass "
                "extremes=(max variable, min variable)"
            )
        pairs.extend((name, high, low) for high, low in known)
    return tuple(pairs)


def _time_mean(derivation: Derivation) -> Derivation:
    import dataclasses

    return dataclasses.replace(derivation, method="time", extremes=())


def _midrange(derivation: Derivation) -> Derivation:
    import dataclasses

    return dataclasses.replace(derivation, statistics=("max", "min"), method="midrange")


def combined_extremes(
    variable: str | Iterable[str] | None = None,
    *,
    interval: int | None = None,
    cumulative: bool = False,
    statistic: Literal["max", "min"] | None = None,
    on_gap: OnGap = "raise",
    short_name: str | None = None,
    param_id: int | None = None,
    units: str | None = None,
) -> Derivation:
    """
    Derived fields holding the max / min of max / min variables (``tmax``, ``tmin``, ``mx2t6`` ...) over longer
    windows, for ``reader.with_derived``.

    A max or min over a window can't be split, only combined: the maximum over 0-12 h is the maximum of the fields
    whose windows are inside 0-12 h and cover it. So ``interval=`` or ``cumulative=True`` is required. ``statistic``
    restricts to max or min fields (default: both, each combined by its own); the other arguments are those of
    `deaccumulated`.
    """
    if statistic not in (None, "max", "min"):
        raise ValueError(f"statistic must be 'max', 'min' or None, not {statistic!r}")
    if interval is None and not cumulative:
        raise ValueError(
            "a max / min window can't be split into shorter ones: pass interval= (windows made of the fields inside "
            "them) or cumulative=True"
        )
    _check(interval, on_gap, None)
    statistics = ("max", "min") if statistic is None else (statistic,)
    return Derivation(
        statistics, _variables(variable), interval, cumulative, False, None, on_gap, False, short_name, param_id, units,
        method="extremes",
    )


@dataclass(frozen=True)
class _Config:
    derivations: tuple[Derivation, ...]
    original: Original
    search: Search


def configure(derivations: tuple[Derivation, ...], original: str, search: Search) -> _Config:
    if not derivations:
        raise ValueError("with_derived() needs at least one derivation (deaccumulated(...), averaged(...) ...)")
    for d in derivations:
        if not isinstance(d, Derivation):
            raise TypeError(
                f"with_derived() takes derivations made by deaccumulated / averaged / combined_extremes, not "
                f"{type(d).__name__}"
            )
    if original not in ("retain", "drop"):
        raise ValueError(f"original must be 'retain' or 'drop', not {original!r}")
    expanded = tuple(e for d in derivations for e in d.expand())
    return _Config(expanded, original, search)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------------------------------------------------
# Headers of GRIB files


@dataclass(frozen=True)
class _Header:
    """The metadata of one GRIB message, read without decoding it."""

    offset: int
    message_id: int
    variable: str
    level: float | None
    level_type: str | None
    member: int | None
    grid_id: str
    reference_time: datetime.datetime | None
    step: int | None
    start_step: int | None
    step_type: str | None
    step_units: str
    units: str | None
    centre: Any
    param_id: Any = None


def _header(message: Any, message_id: int) -> tuple[_Header, int]:
    """The header of a `GribMessage` and the offset of the next message."""
    offset = int(message.try_get_key("offset"))
    length = message.try_get_key("totalLength")
    header = _Header(
        offset,
        message_id,
        message.variable,
        message.level,
        message.level_type,
        message.member,
        message.grid_id,
        message.reference_time,
        message.step,
        message.start_step,
        message.step_type,
        message.get_step_units(),
        message.units,
        message.try_get_key("centre"),
        message.try_get_key("paramId"),
    )
    return header, offset + (int(length) if isinstance(length, (int, float)) and length > 0 else 1)


def _walk(reader: Any, limit: int | None = None) -> list[_Header]:
    """The headers of the messages of a `GribReader`, by random access: nothing is decoded and an iteration in
    progress is not disturbed."""
    from ._reader import GribMessage

    headers: list[_Header] = []
    offset = 0
    while limit is None or len(headers) < limit:
        core = reader._core.messageAt(offset, len(headers))
        if core is None:
            break
        header, offset = _header(GribMessage(core, reader), len(headers))
        headers.append(header)
    return headers


_CATALOG: collections.OrderedDict[tuple[str, int, int], list[_Header]] = collections.OrderedDict()
_CATALOG_SIZE = 512
_CATALOG_LOCK = threading.Lock()


def _catalog(path: str) -> list[_Header]:
    """The headers of a GRIB file, cached by path, size and modification time."""
    from ._reader import GribReader

    stat = os.stat(path)
    key = (os.path.realpath(path), stat.st_size, stat.st_mtime_ns)
    with _CATALOG_LOCK:
        if key in _CATALOG:
            _CATALOG.move_to_end(key)
            return _CATALOG[key]
    headers = _walk(GribReader(path))
    with _CATALOG_LOCK:
        _CATALOG[key] = headers
        while len(_CATALOG) > _CATALOG_SIZE:
            _CATALOG.popitem(last=False)
    return headers


def _first_header(path: str) -> _Header | None:
    """The header of the first message of a file, or None if it does not start with a GRIB message."""
    from ._reader import GribReader

    try:
        with open(path, "rb") as file:
            if file.read(4) != b"GRIB":
                return None
        headers = _walk(GribReader(path), limit=1)
    except Exception:  # noqa: BLE001 - not a GRIB file we can read: not a candidate
        return None
    return headers[0] if headers else None


def _search_paths(reader: Any, search: Search) -> list[str]:
    """The files besides the reader's own to look for the fields of windows in."""
    if search == "file":
        return []
    own = reader._core.getFilePath() if hasattr(reader._core, "getFilePath") else ""
    if search == "directory":
        if not own or not os.path.isfile(own):
            return []
        folder = os.path.dirname(os.path.abspath(own))
        names = sorted(os.listdir(folder))
        candidates = [os.path.join(folder, name) for name in names]
    else:
        items = [search] if isinstance(search, (str, os.PathLike)) else list(search)  # type: ignore[arg-type]
        candidates = []
        for item in items:
            text = os.fspath(item)
            expanded = sorted(glob.glob(text)) if glob.has_magic(text) else [text]
            candidates.extend(expanded)
    paths = []
    for path in candidates:
        if not os.path.isfile(path):
            continue
        if own and os.path.isfile(own) and os.path.samefile(path, own):
            continue
        paths.append(path)
    return paths


# ---------------------------------------------------------------------------------------------------------------------
# Remote files (from_url): the rest of the index, and the indexes of other URLs


@dataclass(frozen=True, eq=False)
class RemoteSource:
    """Where a `GribReader.from_url` came from: with_derived fetches the fields it lacks through the index."""

    location: str
    index: pa.Table
    rows: tuple[int, ...]  # the rows the reader holds
    max_workers: int
    timeout: float
    storage_options: dict[str, Any] | None


#: The window of a statistical field in a wgrib2 index: ``6-12 hour acc fcst``, ``0-1 day max fcst``
_INDEX_WINDOW = re.compile(r"\b\d+-\d+ (?:min|hour|day|month|year)s? (?:acc|ave|avg|max|min)\b")
#: Index columns which are not part of a field's identity (the run, variable, level and member are)
_NOT_IDENTITY = frozenset({"message", "offset", "length", "forecast", "step", "line"})


def _index_identity(index: pa.Table) -> Callable[[int], tuple[Any, ...]]:
    names = [n for n in index.column_names if n not in _NOT_IDENTITY]
    columns = [index.column(n).to_pylist() for n in names]
    return lambda row: tuple(column[row] for column in columns)


def _windowed_rows(index: pa.Table, variables: set[str]) -> list[int]:
    """The rows of statistical fields: their window is written in a wgrib2 index; an ECMWF index does not say, so
    those of the variables the derivations selected."""
    if "forecast" in index.column_names:
        forecasts = index.column("forecast").to_pylist()
        return [i for i, f in enumerate(forecasts) if f and _INDEX_WINDOW.search(f)]
    if "param" in index.column_names:
        params = index.column("param").to_pylist()
        return [i for i, p in enumerate(params) if p in variables]
    return []


def _fetch_rows(location: str, index: pa.Table, rows: list[int], remote: RemoteSource) -> Any:
    from ._reader import GribReader
    from ._remote import fetch_ranges

    offsets = index.column("offset").to_pylist()
    lengths = index.column("length").to_pylist()
    data = fetch_ranges(
        location, [(offsets[i], lengths[i]) for i in rows], max_workers=remote.max_workers, timeout=remote.timeout,
        storage_options=remote.storage_options,
    )  # fmt: skip
    return GribReader.from_bytes(data)


def _pattern_locations(pattern: str, headers: list[_Header], config: _Config) -> list[str]:
    """The URLs of a ``{step}`` pattern for the steps a window could need: from the earliest window start (the start
    of the run for cumulative or interval windows) to the latest end."""
    windowed = [h for h in headers if h.step is not None]
    if not windowed:
        return []
    from_start = any(d.cumulative or d.interval is not None for d in config.derivations)
    low = 0 if from_start else min((h.start_step if h.start_step is not None else 0) for h in windowed)
    high = max(h.step for h in windowed if h.step is not None)
    return [pattern.format(step=step) for step in range(low + 1, high)]


def _remote_sources(remote: RemoteSource, headers: list[_Header], config: _Config) -> list[tuple[str, Any]]:
    """Readers of the fields a from_url reader may need besides its own: the rest of its index, then the matching
    rows of the indexes of ``search=`` URLs (a list, or a pattern with ``{step}``). Only index rows of the same run,
    variable, level and member as the reader's statistical rows are fetched; whether they fit is decided from their
    GRIB headers, like any field."""
    from concurrent.futures import ThreadPoolExecutor

    from ._reader import _find_index

    variables = {h.variable for h in headers}
    identity = _index_identity(remote.index)
    own = set(remote.rows)
    windowed = set(_windowed_rows(remote.index, variables))
    wanted = {identity(i) for i in own if i in windowed}
    if not wanted:
        return []
    sources: list[tuple[str, Any]] = []
    rest = [i for i in sorted(windowed - own) if identity(i) in wanted]
    if rest:
        sources.append(("the rest of this file", _fetch_rows(remote.location, remote.index, rest, remote)))
    search = config.search
    if search in ("directory", "file"):
        return sources
    if isinstance(search, str) and "{step" in search:
        locations = _pattern_locations(search, headers, config)
    else:
        items = [search] if isinstance(search, (str, os.PathLike)) else list(search)  # type: ignore[arg-type]
        locations = [os.fspath(item) for item in items]
    locations = [loc for loc in dict.fromkeys(locations) if loc != remote.location]

    def matching(location: str) -> tuple[str, Any] | None:
        try:
            index = _find_index(location, remote.timeout)
        except FileNotFoundError:
            return None  # no such file (a step that was not published): its windows are gaps
        key = _index_identity(index)
        rows = [i for i in _windowed_rows(index, variables) if key(i) in wanted]
        if not rows:
            return None
        return os.path.basename(location.rstrip("/")) or location, _fetch_rows(location, index, rows, remote)

    with ThreadPoolExecutor(max_workers=max(1, min(remote.max_workers, len(locations) or 1))) as pool:
        sources.extend(found for found in pool.map(matching, locations) if found is not None)
    return sources


# ---------------------------------------------------------------------------------------------------------------------
# Plan


def _window(derivation: Derivation, start: int | None, end: int | None, step_type: str | None, label: str,
            previous: int | None = None) -> tuple[int, int] | None:  # fmt: skip
    if end is None:
        return None
    if derivation.step_type is not None and step_type in (None, "instant"):
        return 0, end  # a run total stored as an instantaneous field
    if start is None or (start == end and derivation.window is not None):
        window = derivation.window
        if window == "since_start":
            return 0, end
        if window == "per_step":
            return (previous if previous is not None else end), end
        hours = _bucket_hours(window) if window else None
        if hours:
            return ((end - 1) // hours) * hours if end > 0 else 0, end
        raise ValueError(
            f"{label}: the start of the {step_type} window is not known (no start_step); for Zarr, say how the store "
            "accumulates with window='since_start', 'per_step' or 'buckets:N'"
        )
    return start, end


def _zarr_param_id(field: Any) -> Any:
    """The paramId a Zarr field records (cfgrib's ``GRIB_paramId``), or None."""
    var = getattr(field, "_var", None)
    attrs = getattr(getattr(var, "array", None), "attrs", None)
    return attrs.get("GRIB_paramId") if hasattr(attrs, "get") else None


def _field(derivation: Derivation, header: _Header, source: int, label: str) -> _Field | None:
    variable, statistic = derivation.role(header.variable, header.step_type)
    if statistic == "instant":
        window = None if header.step is None else (header.step, header.step)
    else:
        window = _window(derivation, header.start_step, header.step, header.step_type, label)
    if window is None:
        return None
    if header.step_units not in _UNIT_HOURS:
        raise ValueError(f"{label}: step units {header.step_units!r} are not supported")
    series = (
        variable, header.level, header.level_type, header.member, header.grid_id, header.reference_time,
        header.step_units, statistic,
    )  # fmt: skip
    return _Field(
        series, variable, statistic, window[0], window[1], _UNIT_HOURS[header.step_units],
        header.reference_time, source, (header.offset, header.message_id), header.message_id, header.param_id,
    )  # fmt: skip


def _order(field: _Field) -> int:
    """The position of a field of this reader in its iteration."""
    return field.message_id if isinstance(field.message_id, int) else -1


@dataclass(frozen=True, eq=False)
class _Planned:
    output: _Output
    derivation: Derivation
    trigger: _Field  # the field of this reader the window ends on: the derived field is yielded after it


def _plan(
    derivation: Derivation,
    own: list[_Field],
    others: list[_Field],
    describe_source: Callable[[int], str],
    searched: int,
) -> list[_Planned]:
    """The windows ending on a field of this reader, planned over its fields and those found elsewhere."""
    midrange = derivation.midrange
    series_own: dict[tuple[Any, ...], list[_Field]] = collections.defaultdict(list)
    for field in own:
        if _windows.plans(field):
            series_own[_windows.group_key(field, midrange)].append(field)
    windows_own = {(f.series, f.start, f.end) for f in own}
    chosen: dict[tuple[Any, ...], _Field] = {}
    ambiguous: dict[tuple[Any, ...], list[int]] = {}
    for field in others:
        key = (field.series, field.start, field.end)
        if _windows.group_key(field, midrange) not in series_own or key in windows_own or not _windows.plans(field):
            continue
        if key in chosen:
            ambiguous.setdefault(key, [chosen[key].source]).append(field.source)
            continue
        chosen[key] = field
    planned: list[_Planned] = []
    for series, fields in series_own.items():
        everything = fields + [f for f in chosen.values() if _windows.group_key(f, midrange) == series]
        ends: dict[int, _Field] = {}
        for f in fields:
            if f.end not in ends or _order(f) > _order(ends[f.end]):
                ends[f.end] = f
        plan = _windows.plan_group(everything, derivation.interval, derivation.cumulative, midrange, derivation.degree)
        for output in plan:
            trigger = ends.get(output.end)
            if trigger is None:
                continue  # the window ends in another file: it is that file's
            in_terms = [f for f, _ in output.terms if f.end == output.end and f.source == 0]
            trigger = max(in_terms, key=_order) if in_terms else trigger  # after the last of them in the file
            for field, _ in output.terms:
                sources = ambiguous.get((field.series, field.start, field.end))
                if sources:
                    files = ", ".join(describe_source(s) for s in sources)
                    raise ValueError(
                        f"{_windows._describe(series)}: the window {field.window} is in several files ({files}), so "
                        "which to use is ambiguous; pass search= with the files to use"
                    )
            planned.append(_Planned(output, derivation, trigger))
    where = f" (looked in this file and {searched} other file(s) of the same run)" if searched else ""
    kept = _windows._apply_on_gap([p.output for p in planned], derivation.on_gap, where)
    keep = {id(o) for o in kept}
    return [p for p in planned if id(p.output) in keep]


# ---------------------------------------------------------------------------------------------------------------------
# State of an iteration


class DerivedState:
    """The plan of one iteration of a reader: which derived fields follow which message, and the readers of the other
    files the windows read from."""

    def __init__(self, reader: Any, config: _Config) -> None:
        self.reader = reader
        self.config = config
        self.queue: collections.deque[Any] = collections.deque()
        # message id -> the windows ending on it. The plan, not the DerivedFields: a field refers to this state, so
        # the state holding its fields would make a cycle (freed only by the garbage collector, with the grids of
        # the readers it holds)
        self.triggers: dict[int | None, list[_Planned]] = {}
        self.dropped: set[int] = set()
        self.headers: dict[int, _Header] = {}  # message_id -> header, of this reader
        self._paths: list[str] = [""]  # source index -> path (0 is the reader itself)
        self._readers: dict[int, Any] = {0: reader}
        self._lock = threading.Lock()
        self.decoded = 0  # messages decoded for derived fields (tests)

    # -- GRIB --

    def prepare_grib(self) -> None:
        reader, config = self.reader, self.config
        headers = _walk(reader)
        self.headers = {h.message_id: h for h in headers}
        selected = [
            (d, [h for h in headers if d.selects(h.variable, h.step_type)]) for d in config.derivations
        ]
        if not any(found for _, found in selected):
            return
        runs = {(h.reference_time, h.centre) for _, found in selected for h in found}
        others: list[tuple[int, _Header]] = []
        searched = 0
        remote = getattr(reader, "_remote", None)
        local = [] if remote is not None else _search_paths(reader, config.search)  # from_url: through the indexes
        for path in local:
            first = _first_header(path)
            if first is None or (first.reference_time, first.centre) not in runs:
                continue
            searched += 1
            index = len(self._paths)
            self._paths.append(path)
            others.extend((index, h) for h in _catalog(path))
        if remote is not None:
            found_headers = [h for _, found in selected for h in found]
            for name, sibling in _remote_sources(remote, found_headers, config):
                searched += 1
                index = len(self._paths)
                self._paths.append(name)
                reader._replay_into(sibling)
                self._readers[index] = sibling
                others.extend((index, h) for h in _walk(sibling))
        for derivation, found in selected:
            own = [f for h in found if (f := _field(derivation, h, 0, repr(h.variable))) is not None]
            elsewhere = [
                f
                for index, h in others
                if derivation.selects(h.variable, h.step_type)
                and (f := _field(derivation, h, index, repr(h.variable))) is not None
            ]
            for planned in _plan(derivation, own, elsewhere, self._describe_source, searched):
                self._add(planned)
            if config.original == "drop":
                self.dropped.update(h.message_id for h in found)

    def _describe_source(self, index: int) -> str:
        return "this file" if index == 0 else os.path.basename(self._paths[index])

    # -- Zarr --

    def prepare_zarr(self) -> None:
        from ._zarr import ZarrField

        reader, config = self.reader, self.config
        fields = list(reader._enumerate())
        for derivation in config.derivations:
            found = [f for f in fields if derivation.selects(f.variable, f.step_type)]
            own: list[_Field] = []
            elsewhere: list[_Field] = []
            seen: set[tuple[str, tuple[int, ...]]] = set()
            for field in found:
                var = field._var
                made = self._zarr_field(derivation, field, 0)
                if made is not None:
                    own.append(made)
                seen.add((var.path, field._index))
            for field in found:
                var = field._var
                if var.lead_pos is None:
                    continue
                position = var.others.index(var.lead_pos)
                for j in range(var.array.shape[var.lead_pos]):
                    index = field._index[:position] + (j,) + field._index[position + 1 :]
                    if (var.path, index) in seen:
                        continue
                    seen.add((var.path, index))
                    made = self._zarr_field(derivation, ZarrField(reader, var, index), 1)
                    if made is not None:
                        elsewhere.append(made)
            if derivation.window == "per_step":
                own, elsewhere = _per_step(own, elsewhere)
            for planned in _plan(derivation, own, elsewhere, lambda _s: "this store", 0):
                self._add(planned)
            if config.original == "drop":
                self.dropped.update(f.field_id for f in found)

    def _zarr_field(self, derivation: Derivation, field: Any, source: int) -> _Field | None:
        label = repr(field.variable)
        step_type = field.step_type if field.step_type is not None else derivation.statistics[0]
        variable, statistic = derivation.role(field.variable, step_type)
        if statistic == "instant":
            window = None if field.step is None else (field.step, field.step)
        else:
            window = _window(derivation, field.start_step, field.step, step_type, label)
        if window is None:
            return None
        series = (
            variable, field.level, field.level_type, field.member, field.grid_id, field.reference_time, "h", statistic,
        )  # fmt: skip
        return _Field(
            series, variable, statistic, window[0], window[1], 1.0, field.reference_time, source, field,
            field.field_id, _zarr_param_id(field),
        )  # fmt: skip

    # -- both --

    def _add(self, planned: _Planned) -> None:
        output = planned.output
        identical = (
            len(output.terms) == 1
            and output.terms[0][0] is planned.trigger
            and output.start == planned.trigger.start
            and not planned.derivation.rate
            and not planned.derivation.renames
        )
        if identical and self.config.original == "retain":
            return  # the message itself is this window: it is yielded already
        self.triggers.setdefault(planned.trigger.message_id, []).append(planned)

    def after(self, field: Any) -> bool:
        """Queues the derived fields ending on ``field``; True if ``field`` itself is to be yielded."""
        key = field.get_grib_message_id() if hasattr(field, "get_grib_message_id") else field.field_id
        planned = self.triggers.get(key)
        if planned:
            self.queue.extend(DerivedField(self, p) for p in planned)
        return key not in self.dropped

    def source_field(self, field: _Field) -> Any:
        """The message (GRIB) or field (Zarr) of an input of a window, ready to decode."""
        from ._reader import GribMessage

        if not isinstance(field.locator, tuple):
            return field.locator
        offset, message_id = field.locator
        reader = self._reader(field.source)
        core = reader._core.messageAt(offset, message_id)
        if core is None:
            raise ValueError(f"no GRIB message at offset {offset} of {self._describe_source(field.source)}")
        with self._lock:
            self.decoded += 1
        return GribMessage(core, reader)

    def _reader(self, index: int) -> Any:
        with self._lock:
            reader = self._readers.get(index)
            if reader is None:
                from ._reader import GribReader

                reader = GribReader(self._paths[index])
                self.reader._replay_into(reader)
                self._readers[index] = reader
            return reader


def _per_step(own: list[_Field], elsewhere: list[_Field]) -> tuple[list[_Field], list[_Field]]:
    """``window="per_step"``: each field covers the time since the previous step of its series."""
    import dataclasses

    every = sorted(own + elsewhere, key=lambda f: (repr(f.series), f.end))
    previous: dict[tuple[Any, ...], int] = {}
    starts: dict[int, int] = {}
    for f in every:
        starts[id(f)] = previous.get(f.series, f.end)
        previous[f.series] = f.end
    remake = lambda f: dataclasses.replace(f, start=starts[id(f)])  # noqa: E731
    return [remake(f) for f in own], [remake(f) for f in elsewhere]


# ---------------------------------------------------------------------------------------------------------------------
# The derived field


class DerivedField:
    """
    A field computed from others of the same series: the amount, mean or max / min over a window. Yielded by a reader
    with ``with_derived``; it implements `Field` and decodes its inputs only when its data are asked for.
    """

    __slots__ = ("_derivation", "_output", "_state", "_trigger")

    derived = True

    def __init__(self, state: DerivedState, planned: _Planned) -> None:
        self._state = state
        self._output = planned.output
        self._derivation = planned.derivation
        self._trigger = planned.trigger

    # -- metadata --

    def _source(self) -> Any:
        return self._state.source_field(self._trigger)

    @property
    def _rate(self) -> Any:
        """The ecCodes parameter of this rate (``rate=True`` of a known accumulation), or None."""
        return _windows.rate_of(self._output) if self._derivation.rate else None

    @property
    def _renamed(self) -> tuple[str, int | None] | None:
        """The shortName and paramId this field takes by default instead of its source's (a rate, a time mean of an
        instantaneous variable, a midrange), or None."""
        return _windows.renamed(self._output, self._derivation.rate)

    @property
    def _param_id(self) -> tuple[bool, int | None]:
        """(whether the paramId is not the source's, the paramId)."""
        if self._derivation.param_id is not None:
            return True, self._derivation.param_id
        known = self._renamed
        return (True, known[1]) if known is not None else (False, None)

    @property
    def variable(self) -> str:
        known = self._renamed
        return self._derivation.short_name or (known[0] if known else self._trigger.variable)

    @property
    def level(self) -> float | None:
        return self._trigger.series[1]

    @property
    def level_type(self) -> str | None:
        return self._trigger.series[2]

    @property
    def member(self) -> int | None:
        return self._trigger.series[3]

    @property
    def grid_id(self) -> str:
        return self._trigger.series[4]

    @property
    def reference_time(self) -> datetime.datetime | None:
        return self._trigger.reference_time

    @property
    def valid_time(self) -> datetime.datetime:
        reference = self._trigger.reference_time
        if reference is None:
            return self._source().valid_time
        return reference + datetime.timedelta(hours=self._output.end * self._trigger.hours)

    @property
    def step(self) -> int | None:
        return self._output.end

    @property
    def start_step(self) -> int | None:
        return self._output.start

    @property
    def step_type(self) -> str | None:
        if self._output.degree is not None:
            return _windows.DEGREE_STEP_TYPE
        known = self._rate
        return known.step_type if known is not None else self._output.statistic

    def _source_units(self) -> str | None:
        source = self._state.headers.get(self._trigger.message_id) if self._trigger.source == 0 else None  # type: ignore[arg-type]
        return source.units if source is not None else self._source().units

    @property
    def units(self) -> str | None:
        if self._derivation.units is not None:
            return self._derivation.units
        if self._output.degree is not None:
            return self._output.degree.units
        source = self._state.headers.get(self._trigger.message_id) if self._trigger.source == 0 else None  # type: ignore[arg-type]
        if self._rate is not None:
            return self._rate.units
        units = source.units if source is not None else self._source().units
        return f"{units} h**-1" if self._derivation.rate and units else units

    @property
    def field_id(self) -> int | None:
        return None

    def get_grib_message_id(self) -> None:
        return None

    def try_get_key(self, name: str) -> Any:
        """A key of the source message, with those describing the window and the parameter replaced."""
        output, derivation = self._output, self._derivation
        overrides: dict[str, Any] = {
            "step": output.end,
            "endStep": output.end,
            "startStep": output.start,
            "stepRange": f"{output.start}-{output.end}",
            "stepType": self.step_type,
        }
        if derivation.short_name is not None or self._renamed is not None:
            overrides["shortName"] = self.variable
        changed, param_id = self._param_id
        if changed:
            overrides["paramId"] = param_id
        if derivation.units is not None or derivation.rate or output.degree is not None:
            overrides["units"] = self.units
        if name in overrides:
            return overrides[name]
        source = self._source()
        return source.try_get_key(name) if hasattr(source, "try_get_key") else None

    def __repr__(self) -> str:
        return (
            f"<DerivedField {self.variable} {self._output.statistic} {self._output.start}-{self._output.end}"
            f" {_windows._describe(self._trigger.series)}>"
        )

    # -- data --

    def _values(
        self,
        base: pa.Table,
        source: Any,
        read: Callable[[Any], pa.Table],
        check: bool,
        *,
        placeholders: bool = False,
        fill: bool = True,
    ) -> pa.Table:
        """``base`` (the table of the window's end field ``source``) with the window's values.

        ``placeholders``: the tables are whole grids from `GribMessage.get_data`, which leaves the points missing under
        a bitmap at the message's missingValue. They are missing while combining (a difference of two placeholders is
        not 0), then, with ``fill``, set back to the end field's missingValue like `get_data` (else left null)."""
        output = self._output
        if output.degree is not None and not output.missing:
            units = self._source_units()
            if units is not None and units not in ("K", "Kelvin", "kelvin"):
                raise ValueError(
                    f"{self!r}: degree days need temperatures in K, but the source's units are {units!r}"
                )
        tables = []
        masked = False
        for field, _ in output.terms:
            if field is self._trigger:
                table, message = base, source
            else:
                message = self._state.source_field(field)
                table = read(message)
                if check or field.source != 0:
                    _same_points(self, base, table)
            if placeholders:
                table, had_bitmap = _without_placeholders(table, message)
                masked = masked or had_bitmap
            tables.append(table)
        clip = output.statistic == "accum" and (
            self._derivation.clip_negative is True
            or (self._derivation.clip_negative == "auto" and self._trigger.variable.lower() in _windows._NON_NEGATIVE)
        )
        values = _windows._combined_values(output, tables, base.num_rows, rate=self._derivation.rate, clip=clip)
        if placeholders and fill and masked and values.null_count:
            missing = source.get_double_parameter_or_default("missingValue", 9999.0)
            values = _pc.fill_null(values, pa.scalar(missing, pa.float64()))
        name = _windows._value_name(base)
        return base.set_column(base.column_names.index(name), name, values)

    def get_data(self, *, names: ColumnNames | None = None, longitudes: Longitudes | None = None) -> pa.Table:
        """The data of the whole grid, as `GribMessage.get_data`, with the values of the window. Points missing in any
        input are missing: at the end field's missingValue, as `GribMessage.get_data` leaves them."""
        source = self._source()
        base = source.get_data(names=names, longitudes=longitudes)
        read = lambda m: m.get_data(names=names, longitudes=longitudes)  # noqa: E731
        return self._values(base, source, read, False, placeholders=True)

    def get_data_with_locations(
        self, *, names: ColumnNames | None = None, longitudes: Longitudes | None = None
    ) -> pa.Table:
        """The rows at the locations set on the reader, as `GribMessage.get_data_with_locations`."""
        source = self._source()
        base = source.get_data_with_locations(names=names, longitudes=longitudes)
        read = lambda m: m.get_data_with_locations(names=names, longitudes=longitudes)  # noqa: E731
        return self._values(base, source, read, False)

    def get_data_in_shapes(
        self, *, names: ColumnNames | None = None, longitudes: Longitudes | None = None
    ) -> pa.Table:
        """The rows inside the shapes set on the reader, as `GribMessage.get_data_in_shapes`."""
        source = self._source()
        base = source.get_data_in_shapes(names=names, longitudes=longitudes)
        read = lambda m: m.get_data_in_shapes(names=names, longitudes=longitudes)  # noqa: E731
        return self._values(base, source, read, False)

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        return self.get_data().__arrow_c_stream__(requested_schema)

    def to_numpy_grid(self) -> Any:
        """The window's values on their 2-D grid, as `GribMessage.to_numpy_grid` (needs numpy); points missing in any
        input are NaN."""
        from ._reader import _numpy_grid

        source = self._source()
        base = source.get_data(names="legacy", longitudes="file")
        read = lambda m: m.get_data(names="legacy", longitudes="file")  # noqa: E731
        table = self._values(base, source, read, False, placeholders=True, fill=False)
        return _numpy_grid(source, table, placeholders=False)

    def _field_meta(self) -> Any:
        from ._reader import _field_meta

        return _field_meta(self)

    def to_xarray(self) -> Any:
        """The field as a CF-style `xarray.DataArray`, as `GribMessage.to_xarray` (needs xarray). ``step`` is the end of
        the window; the attrs ``GRIB_startStep`` and ``GRIB_stepType`` give the window."""
        from . import _gridio

        return _gridio.to_xarray(self.to_numpy_grid(), self._field_meta())

    def to_geotiff(
        self, path: Any, *, cog: bool = False, compress: str = "deflate", nodata: float = math.nan
    ) -> None:
        """Writes the field as a float32 GeoTIFF, as `GribMessage.to_geotiff` (``regular_ll`` grids, needs rasterio);
        the tags include ``startStep`` and ``stepType``."""
        from . import _gridio

        _gridio.to_geotiff(self.to_numpy_grid(), self._field_meta(), path, cog=cog, compress=compress, nodata=nodata)

    def _table(self, reader: Any, with_locations: bool) -> pa.Table:
        """The rows `to_table` writes for this field: those of the end field, with the window's values and identity."""
        source = self._source()
        base = reader._format_field_table(source, with_locations)
        if not with_locations:
            read: Callable[[Any], pa.Table] = lambda m: m.get_data(names="legacy", longitudes="file")  # noqa: E731
        elif reader._shapes is not None:
            read = lambda m: m.get_data_in_shapes(names="legacy", longitudes="file")  # noqa: E731
        else:
            read = lambda m: m.get_data_with_locations(names="legacy", longitudes="file")  # noqa: E731
        table = self._values(base, source, read, False, placeholders=not with_locations)
        return _identity(table, self)


def _without_placeholders(table: pa.Table, message: Any) -> tuple[pa.Table, bool]:
    """``table`` (a whole grid from `GribMessage.get_data`) with its points missing under a bitmap as nulls, and
    whether the message has a bitmap. Zarr fields already give nulls."""
    has_bitmap = getattr(message, "get_numeric_parameter_or_default", None)
    if has_bitmap is None or has_bitmap("bitmapPresent", 0) != 1:
        return table, False
    missing = message.get_double_parameter_or_default("missingValue", 9999.0)
    name = _windows._value_name(table)
    values = table.column(name)
    masked = _windows.pc.if_else(_windows.pc.equal(values, pa.scalar(missing, values.type)), pa.scalar(None, values.type), values)
    return table.set_column(table.column_names.index(name), name, masked), True


def _same_points(field: DerivedField, base: pa.Table, other: pa.Table) -> None:
    if other.num_rows != base.num_rows:
        raise ValueError(
            f"{field!r}: its fields have {base.num_rows} and {other.num_rows} rows, so their points don't line up"
        )
    for name in _windows._COORDINATE_COLUMNS:
        if name in base.column_names and name in other.column_names and not base[name].equals(other[name]):
            raise ValueError(f"{field!r}: its fields are not on the same points (column {name} differs)")


def _identity(table: pa.Table, field: DerivedField) -> pa.Table:
    """The identity columns of `to_table` for a derived field."""
    n = table.num_rows
    names = table.column_names

    def put(name: str, value: Any, data_type: pa.DataType) -> None:
        nonlocal table, names
        if name in names:
            column_type = table.schema.field(name).type
            if pa.types.is_dictionary(column_type):
                array = pa.DictionaryArray.from_arrays(
                    pa.repeat(pa.scalar(0, column_type.index_type), n), pa.array([value], column_type.value_type)
                )
            else:
                array = pa.repeat(pa.scalar(value, column_type), n)
            table = table.set_column(names.index(name), name, array)

    put("message_id", None, pa.int64())
    put("step", field.step, pa.int64())
    put("startStep", field.start_step, pa.int64())
    if field.reference_time is not None:
        put("datetime", field.valid_time, pa.timestamp("us"))
    if field._derivation.short_name is not None or field._renamed is not None:
        put("shortName", field.variable, pa.string())
    changed, param_id = field._param_id
    if changed:
        put("parameterId", param_id, pa.int32())
    return table


def mark(table: pa.Table, derived: bool) -> pa.Table:
    """Adds the ``derived`` column (after ``datetime``, or last) to a table of a reader with ``with_derived``."""
    if "derived" in table.column_names:
        return table
    position = table.column_names.index("datetime") + 1 if "datetime" in table.column_names else table.num_columns
    return table.add_column(position, "derived", pa.repeat(pa.scalar(derived, pa.bool_()), table.num_rows))
