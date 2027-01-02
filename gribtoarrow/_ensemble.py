"""Statistics over the members of an ensemble: mean, spread, extremes, percentiles and probabilities."""

from __future__ import annotations

import math
import os
import re
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from typing import Any

import pyarrow as pa
import pyarrow.compute as _pc

from . import _core, _longitudes, _names, _windows

__all__ = ["ensemble_statistics", "ensemble_statistics_fields"]

#: pyarrow.compute functions are generated at import time, which the type checkers can not see
pc: Any = _pc

_SIMPLE = ("mean", "std", "min", "max")
#: columns of a field's table which are of one member (``uncorrected_value``: of ``with_locations(height=...)``)
_MEMBER_COLUMNS = ("message_id", "member", "modelNo", "derived", "uncorrected_value")


def _numbers(name: str, values: float | Iterable[float] | None) -> list[float]:
    if values is None:
        return []
    given = list(values) if isinstance(values, Iterable) else [values]
    numbers = [float(value) for value in given]
    if not all(map(math.isfinite, numbers)):
        raise ValueError(f"{name}={values!r}: a threshold must be a finite number")
    return numbers


@dataclass(frozen=True)
class _Plan:
    #: (column of the result, column of the accumulator)
    columns: tuple[tuple[str, str], ...]
    percentiles: tuple[float, ...]
    above: tuple[float, ...]
    below: tuple[float, ...]
    ddof: int


def _plan(statistics: str | Iterable[str], above: Any, below: Any, ddof: int) -> _Plan:
    wanted = [statistics] if isinstance(statistics, str) else list(statistics)
    columns: list[tuple[str, str]] = []
    percentiles: list[float] = []
    for name in wanted:
        if name in _SIMPLE:
            columns.append((name, name))
            continue
        found = re.fullmatch(r"p(\d+(?:\.\d+)?)", name) if isinstance(name, str) else None
        percentile = 50.0 if name == "median" else float(found[1]) if found else None
        if percentile is None or percentile > 100:
            raise ValueError(
                f"unknown statistic {name!r}: use 'mean', 'std', 'min', 'max', 'median' or a percentile such as 'p90'"
            )
        columns.append((name, f"percentile{len(percentiles)}"))
        percentiles.append(percentile)
    limits = {"above": _numbers("above", above), "below": _numbers("below", below)}
    for side, values in limits.items():
        columns += [(f"prob_{side}_{value!r}".removesuffix(".0"), f"{side}{i}") for i, value in enumerate(values)]
    names = [name for name, _ in columns]
    if not names:
        raise ValueError("no statistics asked for")
    if len(set(names)) < len(names):
        raise ValueError(f"a statistic is asked for twice: {names}")
    if isinstance(ddof, bool) or not isinstance(ddof, int) or ddof < 0:
        raise ValueError(f"ddof={ddof!r}: expected 0 (the members are the population) or 1 (they are a sample)")
    return _Plan(tuple(columns), tuple(percentiles), tuple(limits["above"]), tuple(limits["below"]), ddof)


def _opened(source: Any) -> Any:
    """The reader of ``source``, or a table of values at points (locations, shapes), which no reader reads."""
    from ._parquet_windows import parquet_files
    from ._reader import _to_table
    from ._table import TableReader

    if _windows._is_reader(source):
        return source
    if _windows._is_table(source):
        table = _to_table(source)
        return TableReader(table) if _is_grid(table.schema) else table
    files = parquet_files(source)
    if files is not None:
        import pyarrow.dataset as pads

        root = os.fspath(source)
        dataset = pads.dataset(files, partitioning="hive", partition_base_dir=root if os.path.isdir(root) else None)
        if not _is_grid(dataset.schema):
            return dataset.to_table()
    from ._open import open as open_source

    return open_source(source)


def _is_grid(schema: pa.Schema) -> bool:
    """Whether a table holds whole fields, and not values at locations or in shapes."""
    names = set(schema.names)
    if "shape_id" in names or "nearestlatitude" in names or "distance" in names:
        return False
    return "point" in names or any(names.issuperset(pair) for pair in _names.GRID_COORDINATES)


def _is_weighted(table: pa.Table) -> bool:
    """Whether a table is of `weighted_mean`: a value for each zone and none of a point."""
    names = set(table.column_names)
    return "coverage" in names and not names & {"distance", "nearestlatitude", "latitude", "lat"}


def _key(field: Any) -> tuple[Any, ...]:
    """What the members of a field have in common."""
    numbers: tuple[Any, ...] = ()
    if field.variable == "unknown":  # several parameters may have no shortName
        numbers = tuple(field.try_get_key(k) for k in ("discipline", "parameterCategory", "parameterNumber"))
    return (
        field.variable, field.level, field.level_type, field.step, field.start_step, field.step_type, field.valid_time,
        field.reference_time, field.grid_id, numbers,
    )  # fmt: skip


def _described(key: tuple[Any, ...]) -> str:
    return f"{key[0]!r} (level {key[1]} {key[2]}, step {key[3]}, valid {key[6]})"


#: the key of a group and a member of it
_Member = tuple[tuple[Any, ...], int]


def _count(members: Iterable[_Member], wanted: set[str] | None) -> dict[tuple[Any, ...], int]:
    """The number of members of each group."""
    groups: dict[tuple[Any, ...], set[int]] = {}
    for key, member in members:
        group = groups.setdefault(key, set())
        if member in group:
            raise ValueError(
                f"member {member} has several fields of {_described(key)}: select one with where(), or variable="
            )
        group.add(member)
    if not groups:
        of = "" if wanted is None else f" of {', '.join(map(repr, sorted(wanted)))}"
        raise ValueError(
            f"no field{of} of an ensemble member found (a table needs the members: write it with identity_columns=True)"
        )
    return {key: len(group) for key, group in groups.items()}


def _split(table: pa.Table) -> tuple[pa.Table, pa.Array]:
    """The columns of the points and the values of a field's table."""
    name = _windows._value_name(table)
    values = table[name].combine_chunks().cast(pa.float64())
    return table.drop_columns([c for c in (*_MEMBER_COLUMNS, name) if c in table.column_names]), values


def _of_reader(
    reader: Any, wanted: set[str] | None, max_workers: int | None, with_locations: bool | None
) -> tuple[dict[tuple[Any, ...], int], Iterator[tuple[tuple[Any, ...], pa.Table, pa.Array]]]:
    """The number of members of each group, and the fields."""
    use = reader._selects_points() if with_locations is None else with_locations

    def selected(field: Any) -> bool:
        return (wanted is None or field.variable in wanted) and field.member is not None

    def read(field: Any) -> tuple[tuple[Any, ...], pa.Table, pa.Array] | None:
        return (_key(field), *_split(reader._field_table(field, use))) if selected(field) else None

    counts = _count(((_key(field), field.member) for field in reader if selected(field)), wanted)
    return counts, (item for item in reader.map(read, ordered=True, max_workers=max_workers) if item is not None)


def _of_points(
    table: pa.Table, wanted: set[str] | None
) -> tuple[dict[tuple[Any, ...], int], Iterator[tuple[tuple[Any, ...], pa.Table, pa.Array]]]:
    """`_of_reader` for a table of values at locations or in shapes."""
    member = next((name for name in ("modelNo", "member") if name in table.column_names), None)
    if member is None or "shortName" not in table.column_names:
        raise ValueError("the table needs the columns shortName and modelNo (or member) to tell the members apart")
    keep = pc.is_valid(table[member])
    if wanted is not None:
        keep = pc.and_(keep, pc.is_in(_plain(table["shortName"]), value_set=pa.array(sorted(wanted), pa.string())))
    table = table.filter(keep)
    names = [name for name in _KEY_COLUMNS if name in table.column_names]
    order = [*names, member, *(["message_id"] if "message_id" in table.column_names else [])]
    plain = pa.table({name: _plain(table[name]) for name in order})
    indices = pc.sort_indices(plain, sort_keys=[(name, "ascending") for name in order])  # stable
    table, plain = table.take(indices), plain.take(indices).combine_chunks()
    n = table.num_rows
    change: Any = pa.array([False] * max(n - 1, 0), pa.bool_())
    for name in order:
        column = plain[name].combine_chunks()
        a, b = column.slice(0, max(n - 1, 0)), column.slice(1)
        differs = pc.fill_null(pc.not_equal(a, b), pc.not_equal(pc.is_null(a), pc.is_null(b)))
        change = pc.or_(change, differs)
    starts = [0, *(i + 1 for i in pc.indices_nonzero(change).to_pylist())] if n else []
    firsts = plain.take(pa.array(starts, pa.int64())).to_pylist()

    def key_of(row: dict[str, Any]) -> tuple[Any, ...]:
        # in the order of `_key`, which `_described` reads
        return tuple(row.get(name) for name in _KEY_COLUMNS)

    lowest: dict[tuple[Any, ...], pa.Array] = {}
    if _is_weighted(table):  # of `weighted_mean`: the members may differ in it, so the lowest is given
        for start, stop, row in zip(starts, [*starts[1:], n], firsts):
            key, coverage = key_of(row), table["coverage"].slice(start, stop - start).combine_chunks()
            known = lowest.get(key, coverage)
            if len(known) == len(coverage):
                lowest[key] = pc.min_element_wise(known, coverage)

    def fields() -> Iterator[tuple[tuple[Any, ...], pa.Table, pa.Array]]:
        seen: dict[tuple[Any, ...], pa.Table] = {}
        for start, stop, row in zip(starts, [*starts[1:], n], firsts):
            key = key_of(row)
            points, values = _split(table.slice(start, stop - start))
            if key in lowest and len(lowest[key]) == len(points):
                points = points.set_column(points.column_names.index("coverage"), "coverage", lowest[key])
            first = seen.setdefault(key, points)
            if len(first) == len(points):  # (`_streamed` raises for another number of rows)
                for name in points.column_names:
                    if not _same(first[name], points[name]):
                        raise ValueError(
                            f"the members of {_described(key)} are not on the same points: column {name!r} differs"
                        )
            yield key, points, values

    return _count(((key_of(row), row[member]) for row in firsts), wanted), fields()


#: what the members of a field have in common in a table, in the order of `_key`
_KEY_COLUMNS = (
    "shortName", "level", "typeOfLevel", "step", "startStep", "parameterId", "datetime", "forecast_date",
)  # fmt: skip


def _plain(column: pa.ChunkedArray) -> pa.ChunkedArray:
    return column.cast(column.type.value_type) if pa.types.is_dictionary(column.type) else column


def _same(a: pa.ChunkedArray, b: pa.ChunkedArray) -> bool:
    a, b = _plain(a), _plain(b)
    if pa.types.is_floating(a.type):  # NaN is not equal to itself
        a, b = (pc.if_else(pc.is_nan(c), None, c) for c in (a, b))
    return a.equals(b)


def _streamed(
    remaining: dict[tuple[Any, ...], int], fields: Iterator[tuple[tuple[Any, ...], pa.Table, pa.Array]], plan: _Plan
) -> Iterator[pa.Table]:
    groups: dict[Any, tuple[pa.Table, _core.EnsembleAccumulator]] = {}
    for key, points, values in fields:
        if key not in groups:
            accumulator = _core.EnsembleAccumulator(
                len(values), list(plan.above), list(plan.below), bool(plan.percentiles)
            )
            groups[key] = (points, accumulator)
        points, accumulator = groups[key]
        if len(values) != len(accumulator):
            raise ValueError(
                f"the members of {_described(key)} are not on the same points: {len(accumulator)} and {len(values)} rows"
            )
        accumulator.add(values)
        remaining[key] -= 1
        if remaining[key]:
            continue
        del groups[key]
        found = pa.table(accumulator.result(list(plan.percentiles), plan.ddof))
        for name, column in (*plan.columns, ("members", "count")):
            if name in points.column_names:
                raise ValueError(f"the locations or shapes have a column {name!r}, the name of a result: rename it")
            points = points.append_column(name, found[column])
        yield points


def ensemble_statistics_fields(
    source: Any,
    variable: str | Iterable[str] | None = None,
    *,
    statistics: str | Iterable[str] = _SIMPLE,
    above: float | Iterable[float] | None = None,
    below: float | Iterable[float] | None = None,
    ddof: int = 0,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> Iterator[pa.Table]:
    """
    `ensemble_statistics`, streamed: one table for each variable, level and time, as soon as its last member is read.
    The arguments are those of `ensemble_statistics`.

    Examples
    --------
    >>> for table in gribtoarrow.ensemble_statistics_fields("gep*.t00z.pgrb2a.0p50.f024"):
    ...     writer.write_table(table)
    """
    plan = _plan(statistics, above, below, ddof)
    wanted = _windows._wanted(variable)
    opened = _opened(source)
    naming, lons = _names.resolve(names, None), "file"
    if not isinstance(opened, pa.Table):
        naming, lons = _names.resolve(names, opened), _longitudes.resolve(longitudes, opened)
    counts, fields = (
        _of_points(opened, wanted)
        if isinstance(opened, pa.Table)
        else _of_reader(opened, wanted, max_workers, with_locations)
    )
    return (_names.apply(table, naming, lons) for table in _streamed(counts, fields, plan))


def ensemble_statistics(
    source: Any,
    variable: str | Iterable[str] | None = None,
    *,
    statistics: str | Iterable[str] = _SIMPLE,
    above: float | Iterable[float] | None = None,
    below: float | Iterable[float] | None = None,
    ddof: int = 0,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> pa.Table:
    """
    Statistics over the members of an ensemble, at each point.

    Parameters
    ----------
    source : reader, path, pattern, list of paths, Arrow table or Parquet dataset
        What holds the members, e.g. a file for each: ``"gep*.t00z.pgrb2a.0p50.f024"``. A reader keeps its ``where``,
        ``with_locations``, ``with_shapes``, ``with_conversions`` and ``with_derived``. A table, or Parquet files, must
        say which member a row is of: write them with ``identity_columns=True`` (values at locations always do).
    variable : str or iterable of str, optional
        The GRIB shortName (Zarr variable) of the fields, all by default. Others are not decoded.
    statistics : str or iterable of str, default ("mean", "std", "min", "max")
        Any of these, ``"median"``, and percentiles such as ``"p90"`` or ``"p2.5"`` (interpolated linearly between
        the members, as numpy does). May be empty with ``above`` or ``below``.
    above, below : float or iterable of float, optional
        Thresholds, in the unit of the values (after ``with_conversions``). Each gives the fraction of the members
        which are strictly above / below it, from 0 to 1, as the column ``prob_above_303.15``.
    ddof : int, default 0
        The divisor of ``std`` is the number of members less this: 0 takes the members as the whole population, as the
        published spread of ECMWF does, 1 as a sample, as that of NOAA does.
    max_workers : int, optional
        Decoding threads, see ``map``.
    with_locations : bool, optional
        Read the fields with locations / shapes, as ``to_table``. By default if the reader has any.
    names, longitudes : optional
        The names and the longitudes of the columns, as in ``to_table``. A table of values at locations or in shapes
        keeps its longitudes.

    Returns
    -------
    pyarrow.Table
        A row per point of each variable, level, time and run: the columns of ``to_table`` without ``message_id``, the
        member and the value, then those of the statistics, and ``members``, the number of members with a value at the
        point. A statistic is null where no member has one. ``coverage``, in a table of `weighted_mean`, is the lowest of
        the members.

    Raises
    ------
    ValueError
        If no field is of an ensemble member, a member has a field twice, or the members are not on the same points.

    Notes
    -----
    All the members count, the control (often member 0) too: leave it out with ``where(member=range(1, 31))``. Fields
    without a member, such as a deterministic run, the control of ECMWF's IFS or a published ensemble mean, are left out. Members are not required
    to be complete: compare ``members`` with the number you expect.

    The metadata are read first, then each field is decoded once and added to its statistics. Only percentiles keep the
    values of the members, 8 bytes each: 240 MB for 30 members of a field of a million points. That is held for
    every field of which some members are still to be read: with a file for each member, for all the fields selected.

    Examples
    --------
    >>> reader = gribtoarrow.open("gep*.t00z.pgrb2a.0p50.f024").with_locations(stations)
    >>> gribtoarrow.ensemble_statistics(reader, "2t", statistics=["mean", "std", "p90"], above=[303.15])

    The probability of more than 10 mm in 6 hours:

    >>> reader = gribtoarrow.open("gep*.f0*").with_derived(gribtoarrow.deaccumulated("tp"), original="drop")
    >>> gribtoarrow.ensemble_statistics(reader, statistics=(), above=10)
    """
    return pa.concat_tables(
        ensemble_statistics_fields(
            source, variable, statistics=statistics, above=above, below=below, ddof=ddof, max_workers=max_workers,
            with_locations=with_locations, names=names, longitudes=longitudes,
        )
    )  # fmt: skip
