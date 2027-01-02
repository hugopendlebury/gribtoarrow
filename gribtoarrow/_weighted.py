"""Weighted averages and sums over places: locations with a weight of their own, or the grid points of shapes by area."""

from __future__ import annotations

import math
import os
import threading
from collections import Counter
from collections.abc import Iterable
from typing import Any, Literal, NamedTuple

import pyarrow as pa
import pyarrow.compute as _pc

from . import _windows

__all__ = ["weighted_mean"]

#: pyarrow.compute functions are generated at import time, which the type checkers can not see
pc: Any = _pc

#: the columns which identify a field
_FIELD_COLUMNS = frozenset(
    ("message_id", "shortName", "step", "startStep", "level", "typeOfLevel", "parameterId", "modelNo", "forecast_date", "datetime", "derived")
)  # fmt: skip
_RESULTS = ("value", "coverage")
_WEIGHT, _WEIGHTED, _VALID = "__weight", "__weighted", "__valid"
_SUMS = [(_WEIGHT, "sum"), (_WEIGHT, "count"), (_VALID, "sum"), (_VALID, "count"), (_WEIGHTED, "sum")]


def _plain(column: Any) -> pa.Array:
    """In one chunk and not dictionary encoded."""
    column = column.combine_chunks() if isinstance(column, pa.ChunkedArray) else column
    return column.cast(column.type.value_type) if pa.types.is_dictionary(column.type) else column


def _names_of(by: str | Iterable[str] | None) -> list[str]:
    names = [] if by is None else [by] if isinstance(by, str) else list(by)
    for name in names:
        if name in _FIELD_COLUMNS or name in _RESULTS:
            raise ValueError(f"by={name!r} is a column of the result already: fields are never averaged together")
    if len(set(names)) != len(names):
        raise ValueError(f"by= has a column twice: {names}")
    return names


def _require(table: pa.Table, names: Iterable[str], what: str) -> None:
    for name in names:
        if name not in table.column_names:
            raise ValueError(f"{what} have no column {name!r}, only {', '.join(map(repr, table.column_names))}")


def _column_weights(table: pa.Table, weight: str | None, what: str) -> pa.Array:
    """The column ``weight`` (1 for None), checked."""
    if weight is None:
        return pa.repeat(pa.scalar(1.0), table.num_rows)
    _require(table, [weight], what)
    column = _plain(table[weight])
    if not (pa.types.is_integer(column.type) or pa.types.is_floating(column.type) or pa.types.is_decimal(column.type)):
        raise ValueError(f"the weights {weight!r} must be numbers, not {column.type}")
    weights = column.cast(pa.float64())
    bad = pc.invert(pc.fill_null(pc.and_(pc.is_finite(weights), pc.greater_equal(weights, 0.0)), False))
    count = pc.sum(bad).as_py() or 0
    if count:
        at = pc.index(bad, True).as_py()
        raise ValueError(
            f"{count} of the weights {weight!r} are missing, negative or not finite (the first: {column[at].as_py()!r} in row {at})"
        )
    return weights


class _Groups(NamedTuple):
    """All the groups there are, whether a field has values for them or not."""

    names: pa.Table
    keys: list[tuple[Any, ...]]
    #: (the sum of the weights, the number of places) of each group; None: those of the rows
    totals: list[tuple[float, int]] | None


def _rows(table: pa.Table, names: list[str]) -> list[tuple[Any, ...]]:
    return list(zip(*(table[name].to_pylist() for name in names))) if names else [()] * table.num_rows


def _described(by: list[str], key: tuple[Any, ...]) -> str:
    return f"the group {', '.join(f'{n}={v!r}' for n, v in zip(by, key))}" if by else "all the places"


def _check_totals(by: list[str], keys: Iterable[tuple[Any, ...]], totals: Iterable[float]) -> None:
    for key, total in zip(keys, totals):
        if not total > 0:
            raise ValueError(f"the weights of {_described(by, key)} add up to 0")


def _groups_of(locations: pa.Table, by: list[str], weight: str | None) -> _Groups:
    _require(locations, by, "the locations")
    weights = _column_weights(locations, weight, "the locations")
    if not locations.num_rows:
        raise ValueError("there are no locations")
    found = _grouped(pa.table({**{n: _plain(locations[n]) for n in by}, _WEIGHT: weights}), by, [(_WEIGHT, "sum"), (_WEIGHT, "count")])
    keys = _rows(found, by)
    sums = found[f"{_WEIGHT}_sum"].to_pylist()
    _check_totals(by, keys, sums)
    return _Groups(found.select(by), keys, list(zip(sums, found[f"{_WEIGHT}_count"].to_pylist())))


def _grouped(table: pa.Table, keys: list[str], aggregations: list[tuple[str, str]]) -> pa.Table:
    """`Table.group_by`, with the groups in the order in which they appear, and a single one without keys."""
    wanted = [*keys, *(f"{column}_{function}" for column, function in aggregations)]
    table = table.append_column("__row", pa.array(range(table.num_rows), pa.int64()))
    if not keys:
        table, keys = table.append_column("__all", pa.repeat(pa.scalar(0, pa.int8()), table.num_rows)), ["__all"]
    found = table.group_by(keys, use_threads=False).aggregate([*aggregations, ("__row", "min")])
    # (pyarrow does not promise an order, and gives another one for more than a few groups)
    return found.take(pc.sort_indices(found["__row_min"])).select(wanted)


def _totalled(table: pa.Table, keys: list[str], weights: pa.Array) -> pa.Table:
    """Per group of ``keys``: the sums of the weights, of the weights which have a value, and of weight * value."""
    values = _plain(table[_windows._value_name(table)]).cast(pa.float64())
    valid = pc.fill_null(pc.invert(pc.is_nan(values)), False)
    nothing = pa.scalar(None, pa.float64())
    rows = pa.table(
        {
            **{name: _plain(table[name]) for name in keys},
            _WEIGHT: weights,
            _VALID: pc.if_else(valid, weights, nothing),
            _WEIGHTED: pc.if_else(valid, pc.multiply(weights, values), nothing),
        }
    )
    return _grouped(rows, keys, _SUMS)


def _result(
    found: pa.Table, at: list[int | None], totals: list[tuple[float, int]] | None, mean: bool
) -> tuple[pa.Array, pa.Array]:
    """``value`` and ``coverage`` of the rows ``at`` of ``found`` (None: no place of the group is in the grid)."""
    columns = [found[f"{name}_{function}"].to_pylist() for name, function in _SUMS]
    values: list[float | None] = []
    coverage: list[float] = []
    for i, row in enumerate(at):
        here = [c[row] for c in columns] if row is not None else [0.0, 0, None, 0, None]
        total, count = here[:2] if totals is None else totals[i]
        valid, valid_count, weighted = here[2:]
        if valid_count > count or (valid or 0.0) > total * (1 + 1e-9):
            raise ValueError("the table has more places than locations=: pass the locations the table was made with")
        if not valid:  # no value, or only at places which do not count
            values.append(None)
            coverage.append(0.0)
            continue
        values.append(weighted / valid if mean else weighted)
        # exactly 1 if nothing is missing, whatever the rounding of the sums
        coverage.append(1.0 if valid_count == count else min(valid / total, 1.0))
    return pa.array(values, pa.float64()), pa.array(coverage, pa.float64())


# ---------------------------------------------------------------------------------------------------------------------
# The area of the grid cells


def _radians(column: Any) -> pa.Array:
    return pc.multiply(_plain(column).cast(pa.float64()), math.pi / 180)


def _regular(table: pa.Table, keys: list[str]) -> bool:
    """Whether the points of each field (``keys``) have the same spacing in longitude in every row of latitude, as on a
    regular grid. On a projected grid hardly two points share a latitude, on a reduced one the spacing differs."""
    points = pa.table({name: _plain(table[name]) for name in (*keys, "latitude", "longitude")})
    points = _grouped(points, points.column_names, [])  # shapes may share points
    n = points.num_rows
    if n < 2:
        return True
    points = points.take(pc.sort_indices(points, sort_keys=[(name, "ascending") for name in points.column_names]))
    row = [*keys, "latitude"]
    before, after = points.slice(0, n - 1), points.slice(1)
    same: Any = pa.repeat(pa.scalar(True), n - 1)
    for name in row:
        x, y = _plain(before[name]), _plain(after[name])
        same = pc.and_(same, pc.fill_null(pc.equal(x, y), pc.and_(pc.is_null(x), pc.is_null(y))))
    gap = pc.subtract(_plain(after["longitude"]), _plain(before["longitude"]))
    gaps = _grouped(after.append_column("gap", gap).filter(same), row, [("gap", "min")])
    spacings: dict[tuple[Any, ...], list[float]] = {}
    for key, spacing in zip(_rows(gaps, keys), gaps["gap_min"].to_pylist()):
        spacings.setdefault(key, []).append(spacing)
    for key, count in Counter(_rows(_grouped(points, row, []), keys)).items():
        found = spacings.get(key, [])
        if count > 1 and 2 * len(found) < count:
            return False
        # a row with a hole in the shape may have a multiple of the spacing
        ratios = [spacing / min(found) for spacing in found]
        if any(abs(ratio - round(ratio)) > 0.002 * ratio for ratio in ratios):
            return False
    return True


def _cos(latitude: pa.Array) -> pa.Array:
    return pc.max_element_wise(pc.cos(latitude), 0.0)  # (the cosine of 90 degrees is 6e-17)


def _lambert(latitude: pa.Array, first: float, second: float) -> pa.Array:
    """1 / (scale of a conformal cone) ^ 2, up to a constant."""
    first, second = math.radians(first), math.radians(second)
    if abs(first - second) < 1e-9:
        n = math.sin(first)
    else:
        tangent = math.tan(math.pi / 4 + second / 2) / math.tan(math.pi / 4 + first / 2)
        n = math.log(math.cos(first) / math.cos(second)) / math.log(tangent)
    half = pc.tan(pc.add(pc.divide(latitude, 2.0), math.pi / 4))
    return pc.power(pc.multiply(pc.cos(latitude), pc.power(half, n)), 2.0)


def _message_area(message: Any, table: pa.Table) -> pa.Array | None:
    """The area of the cell of each point of a GRIB message, up to a constant; None for a grid it is not known for."""
    grid = message.get_string_parameter_or_default("gridType", "")
    latitude = _radians(table["latitude"])

    def key(name: str) -> float:
        return float(message.get_double_parameter_or_default(name, 0.0))

    if grid in ("regular_ll", "regular_gg"):
        return _cos(latitude)
    if grid in ("lambert_azimuthal_equal_area", "healpix"):
        return pa.repeat(pa.scalar(1.0), table.num_rows)
    # conformal projections: the cells are equal on the map, which is enlarged by a scale that depends on the latitude
    if grid == "mercator":
        return pc.power(_cos(latitude), 2.0)
    if grid == "polar_stereographic":
        south = int(key("projectionCentreFlag")) != 0
        sine = pc.sin(latitude)
        return pc.power(pc.subtract(1.0, sine) if south else pc.add(1.0, sine), 2.0)
    if grid == "lambert":
        return _lambert(latitude, key("Latin1InDegrees"), key("Latin2InDegrees"))
    if grid == "rotated_ll":  # the cosine of the latitude in the rotated system
        pole, meridian = math.radians(-key("latitudeOfSouthernPoleInDegrees")), key("longitudeOfSouthernPoleInDegrees")
        longitude = pc.subtract(_radians(table["longitude"]), math.radians(meridian + 180))
        sine = pc.add(
            pc.multiply(pc.sin(latitude), math.sin(pole)),
            pc.multiply(pc.multiply(pc.cos(latitude), math.cos(pole)), pc.cos(longitude)),
        )
        return pc.sqrt(pc.max_element_wise(pc.subtract(1.0, pc.multiply(sine, sine)), 0.0))
    return None


class _Areas:
    """The areas of the cells of the points in shapes, up to a constant for each grid."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        #: of reduced grids: latitudes, and the spacing of the points in longitude there
        self._spacing: dict[str, tuple[pa.Array, pa.Array]] = {}

    def of(self, field: Any, table: pa.Table) -> pa.Array:
        from ._derived import DerivedField
        from ._reader import GribMessage

        source = field._source() if isinstance(field, DerivedField) else field
        area = None
        if isinstance(source, GribMessage):
            if source.get_string_parameter_or_default("gridType", "").startswith("reduced_"):
                area = self._reduced(source, table)
            else:
                area = _message_area(source, table)
        return self.checked(table, []) if area is None else _times_fraction(area, table)

    @staticmethod
    def checked(table: pa.Table, keys: list[str]) -> pa.Array:
        """Of a table or field which does not say what grid it is on."""
        if not _regular(table, keys):
            raise ValueError(
                "the area of the grid cells is not known: the points are not on a regular latitude / longitude grid. "
                "Pass the reader of the GRIB file with with_shapes, or a table with a column of weights as weight="
            )
        return _times_fraction(_cos(_radians(table["latitude"])), table)

    def _reduced(self, message: Any, table: pa.Table) -> pa.Array:
        """The cells of a row are as wide as its points are apart, which differs from row to row."""
        with self._lock:
            known = self._spacing.get(message.grid_id)
            if known is None:
                latitudes, longitudes, _ = message._h3_grid()
                grid = pa.table({"latitude": latitudes, "longitude": longitudes})
                grid = grid.take(pc.sort_indices(grid, sort_keys=[("latitude", "ascending"), ("longitude", "ascending")]))
                before, after = grid.slice(0, max(len(grid) - 1, 0)), grid.slice(1)
                gap = pc.subtract(_plain(after["longitude"]), _plain(before["longitude"]))
                same = pc.equal(_plain(after["latitude"]), _plain(before["latitude"]))
                rows = _grouped(after.append_column("gap", gap).filter(same), ["latitude"], [("gap", "min")])
                known = self._spacing[message.grid_id] = (_plain(rows["latitude"]), _plain(rows["gap_min"]))
        row = pc.index_in(_plain(table["latitude"]), value_set=known[0])
        if row.null_count:
            raise ValueError("the area of the grid cells is not known: a row of the reduced grid has a single point")
        return _times_fraction(pc.multiply(_cos(_radians(table["latitude"])), known[1].take(row)), table)


def _times_fraction(area: pa.Array, table: pa.Table) -> pa.Array:
    if "fraction" not in table.column_names:
        return area
    return pc.multiply(area, _plain(table["fraction"]).cast(pa.float64()))


# ---------------------------------------------------------------------------------------------------------------------
# Sources


def _check_rank(table: pa.Table) -> None:
    if "rank" in table.column_names:
        raise ValueError("several neighbours of each location: use interpolate='idw' for one value per location")


def _of_reader(
    reader: Any, wanted: set[str] | None, by: list[str] | None, weight: str | None, mean: bool, max_workers: int | None
) -> list[pa.Table]:
    areas = _Areas()
    shapes = reader._shapes is not None
    if shapes:
        if weight is not None:
            raise ValueError(
                "weight= is for locations, the points of shapes are weighted by area. To combine the means of several "
                "shapes, pass the result to weighted_mean again with by= and weight="
            )
        passthrough = reader._shapes.passthrough
        by = ["shape_id", "shape"] if by is None else by
        _require(passthrough, by, "the shapes")
        names = _grouped(pa.table({name: _plain(passthrough[name]) for name in by}) if by else passthrough, by, [])
        groups = _Groups(names.select(by), _rows(names, by), None)
    elif reader._locations is not None:
        by = by or []
        _check_rank(reader._locations)
        if reader._location_options.rank:
            raise ValueError("neighbours= gives several rows per location: add interpolate='idw' for one value")
        groups = _groups_of(reader._locations, by, weight)
    else:
        raise ValueError("the reader has no places: use with_locations or with_shapes")
    own = set((reader._shapes.passthrough if shapes else reader._locations).column_names)

    def read(field: Any) -> pa.Table | None:
        if wanted is not None and field.variable not in wanted:
            return None
        table = reader._field_table(field, True)
        columns = [name for name in table.column_names if name in _FIELD_COLUMNS and name not in own]
        if table.num_rows:
            identity = table.select(columns).slice(0, 1)
        else:  # no place is in the grid: what the field is, from its grid
            whole = reader._field_table(field, False, identity_columns=True)
            identity = whole.select([name for name in columns if name in whole.column_names]).slice(0, 1)
        weights = areas.of(field, table) if shapes else _column_weights(table, weight, "the locations")
        found = _totalled(table, by, weights)
        position = {key: i for i, key in enumerate(_rows(found, by))} if table.num_rows else {}
        value, coverage = _result(found, [position.get(key) for key in groups.keys], groups.totals, mean)
        n = len(groups.keys)
        result = identity.take(pa.repeat(pa.scalar(0, pa.int64()), n))
        for name in by:
            result = result.append_column(name, groups.names[name])
        return result.append_column("value", value).append_column("coverage", coverage)

    return [table for table in reader.map(read, ordered=True, max_workers=max_workers) if table is not None]


def _of_table(
    table: pa.Table, wanted: set[str] | None, by: list[str] | None, weight: str | None, locations: Any, mean: bool
) -> pa.Table:
    _check_rank(table)
    shapes = "shape_id" in table.column_names
    if by is None:
        by = [name for name in ("shape_id", "shape") if shapes and name in table.column_names]
    _require(table, by, "the rows")
    if wanted is not None:
        _require(table, ["shortName"], "the rows")
        table = table.filter(pc.is_in(_plain(table["shortName"]), value_set=pa.array(sorted(wanted), pa.string())))
    columns = [name for name in table.column_names if name in _FIELD_COLUMNS]
    # of `gribtoarrow points`, which writes the values of several files
    columns = [*(["file"] if table.column_names[0] == "file" else []), *columns]
    if not columns:
        raise ValueError(f"no column says which field a row is of (such as shortName or datetime): {table.column_names}")
    by = [name for name in by if name != "file" or "file" not in columns]
    if not table.num_rows:
        return table
    if shapes and weight is None:
        if "latitude" not in table.column_names:
            raise ValueError("weight= is needed: the table has no grid points, of which the area could be the weight")
        weights = _Areas.checked(table, columns)
    else:
        weights = _column_weights(table, weight, "the rows")
    found = _totalled(table, [*columns, *by], weights)
    if locations is None:
        keys = _rows(found, by)
        _check_totals(by, keys, found[f"{_WEIGHT}_sum"].to_pylist())
        result = found.select([*columns, *by])
        value, coverage = _result(found, list(range(found.num_rows)), None, mean)
    else:
        groups = _groups_of(locations, by, weight)
        position = {(f, g): i for i, (f, g) in enumerate(zip(_rows(found, columns), _rows(found, by)))}
        unknown = {g for _, g in position} - set(groups.keys)
        if unknown:
            raise ValueError(f"locations= does not have {_described(by, next(iter(unknown)))}, which the table has")
        fields: dict[tuple[Any, ...], int] = {}
        for (field, _), i in position.items():
            fields.setdefault(field, i)
        n = len(groups.keys)
        result = found.select(columns).take(pa.array([i for i in fields.values() for _ in range(n)], pa.int64()))
        again = groups.names.take(pa.array(list(range(n)) * len(fields), pa.int64()))
        for name in by:
            result = result.append_column(name, again[name].cast(found.schema.field(name).type))
        value, coverage = _result(
            found, [position.get((f, g)) for f in fields for g in groups.keys], (groups.totals or []) * len(fields), mean
        )
    for i, name in enumerate(result.column_names):  # the names of variables as they were, dictionary encoded
        if name in columns and pa.types.is_dictionary(table.schema.field(name).type):
            encoded = _plain(result[name]).dictionary_encode()
            result = result.set_column(i, name, encoded.cast(table.schema.field(name).type))
    return result.append_column("value", value).append_column("coverage", coverage)


def weighted_mean(
    source: Any,
    variable: str | Iterable[str] | None = None,
    *,
    by: str | Iterable[str] | None = None,
    weight: str | None = None,
    statistic: Literal["mean", "sum"] = "mean",
    locations: Any = None,
    max_workers: int | None = None,
) -> pa.Table:
    """
    One value for each zone: the mean (or the sum) of each field over places, weighted by population, installed MW or
    any other number, or over shapes, weighted by area.

    Parameters
    ----------
    source : reader, Arrow table or Parquet dataset
        A reader with ``with_locations`` or ``with_shapes``, or a table of values at locations or in shapes, such as
        ``to_table``, ``time_degree_days`` and this function give, or Parquet files of one.
    variable : str or iterable of str, optional
        The GRIB shortName (Zarr variable) of the fields, all by default. Others are not decoded.
    by : str or iterable of str, optional
        The columns of the locations, or properties of the shapes, which say which group a place is in. A location may
        be in several groups, as several rows. By default all the locations are one group, and each shape is one.
    weight : str, optional
        The column with the weight of each location: needed for the mean. Shapes are weighted by the area of the grid
        cells, and by the part of them inside the shape with ``cells="fraction"``.
    statistic : {"mean", "sum"}, default "mean"
        ``"sum"`` adds up ``value * weight``, or the values without ``weight``: for values which are amounts of each
        place, such as MW. For locations only.
    locations : table or path of a CSV file, optional
        For a table as ``source``: the locations it was made with. A location outside the grid has no row in a table,
        so without this it is not known to be missing. A reader knows its locations.
    max_workers : int, optional
        Decoding threads, see ``map``.

    Returns
    -------
    pyarrow.Table
        A row per field (each variable, level, time and member) and group: the columns of ``to_table`` which identify
        the field, those of ``by``, ``value``, and ``coverage``, the share of the weight which had a value, from 0 to 1.

    Raises
    ------
    ValueError
        If a weight is missing, negative or not finite, the weights of a group add up to 0, a column does not exist, no
        field is found, or the area of the grid cells is not known.

    Notes
    -----
    A place without a value, or outside the grid, is left out and lowers ``coverage``. The value of a group without any is
    null. A sum with a ``coverage`` below 1 is too low: it has only the places with a value.

    Whatever is not linear comes before the average: the degree days of each place and then their mean, not the degree
    days of the mean temperature. For an ensemble average each member, then pass the result to `ensemble_statistics`.

    Examples
    --------
    >>> reader = gribtoarrow.open("gfs.t00z.pgrb2.0p25.f024").with_locations("zones.csv")   # lat, lon, zone, population
    >>> gribtoarrow.weighted_mean(reader, "2t", by="zone", weight="population")

    The percentiles of an ensemble for each zone:

    >>> members = gribtoarrow.open("gep*.t00z.pgrb2a.0p50.f024").with_locations("zones.csv")
    >>> zones = gribtoarrow.weighted_mean(members, "2t", by="zone", weight="population")
    >>> gribtoarrow.ensemble_statistics(zones, statistics=["p10", "median", "p90"])
    """
    from ._ensemble import _opened
    from ._reader import _read_csv, _to_table

    if statistic not in ("mean", "sum"):
        raise ValueError(f"statistic must be 'mean' or 'sum', got {statistic!r}")
    groups = None if by is None else _names_of(by)
    wanted = _windows._wanted(variable)
    opened = _opened(source)
    is_table = isinstance(opened, pa.Table)
    shapes = "shape_id" in opened.column_names if is_table else opened._shapes is not None
    if statistic == "sum" and shapes and weight is None:
        raise ValueError("statistic='sum' is for locations: the values in a shape depend on how fine the grid is")
    if statistic == "mean" and weight is None and not shapes and (is_table or opened._locations is not None):
        raise ValueError("weight= is needed: the column with the weight of each location")
    if is_table:
        if locations is not None:
            if shapes:
                raise ValueError("locations= is for a table of values at locations, not in shapes")
            locations = _read_csv(locations) if isinstance(locations, (str, os.PathLike)) else _to_table(locations)
        tables = [_of_table(opened, wanted, groups, weight, locations, statistic == "mean")]
    else:
        if locations is not None:
            raise ValueError("locations= is for a table: give a reader its locations by with_locations")
        tables = _of_reader(opened, wanted, groups, weight, statistic == "mean", max_workers)
    if not sum(table.num_rows for table in tables):
        of = "" if wanted is None else f" of {', '.join(map(repr, sorted(wanted)))}"
        raise ValueError(f"no field{of} found")
    return pa.concat_tables(tables)
