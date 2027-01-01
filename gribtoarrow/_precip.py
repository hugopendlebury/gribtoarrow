"""Precipitation type and snowfall (#66): one categorical precipitation type from the producers' encodings, and the
depth of new snow from its water equivalent.

Precipitation type
------------------
Producers encode it in two ways:

* a code field, ECMWF ``ptype`` (paramId 260015, units "(Code table 4.201)"): one value per point holding a code of
  GRIB2 code table 4.201 (ECMWF uses 0 none, 1 rain, 3 freezing rain, 5 snow, 6 wet snow, 7 mixture of rain and
  snow, 8 ice pellets, 11 drizzle and 12 freezing drizzle);
* four categorical flags, NCEP ``crain`` / ``csnow`` / ``cfrzr`` / ``cicep`` (GFS, GEFS, HRRR; units "(Code table
  4.222)", 1 = yes). In GFS / GEFS they are time averages over the window (``0-3``), so a value is a fraction of the
  window (the GEFS f003 fixture holds only 0 and 1 though).

`precip_type` gives both on the scale of code table 4.201 in the column ``precip_type``, with the name of the code in
``precip_type_name``. From flags a flag is *set* where it is at least ``threshold`` (default 0.5); when several are
set the most severe wins: freezing rain (3), then ice pellets (8), then snow (5), then rain (1); none set is 0 (no
precipitation). Code table 4.201 is the one of the ecCodes the package is built with.

Snowfall
--------
`snow_depth` multiplies the water equivalent of the snowfall by a snow-to-liquid ratio: a fixed one (default 10) or
the one of `snow_to_liquid_ratio`, which depends on the air temperature.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Iterator
from typing import Any, Literal

import pyarrow as pa
import pyarrow.compute as _pc

from . import _longitudes, _names, _variables
from ._wind import _as_float_array, _plain

#: pyarrow.compute functions are generated at import time, which the type checkers can not see
pc: Any = _pc

__all__ = [
    "PRECIP_TYPES",
    "precip_type",
    "precip_type_fields",
    "snow_depth",
    "snow_depth_fields",
    "snow_to_liquid_ratio",
]

#: GRIB2 code table 4.201 (ecCodes), the codes this module can return
PRECIP_TYPES: dict[int, str] = {
    0: "No precipitation",
    1: "Rain",
    2: "Thunderstorm",
    3: "Freezing rain",
    4: "Mixed/ice",
    5: "Snow",
    6: "Wet snow",
    7: "Mixture of rain and snow",
    8: "Ice pellets",
    9: "Graupel",
    10: "Hail",
    11: "Drizzle",
    12: "Freezing drizzle",
}
_MISSING_CODE = 255  # "Missing" of the table: the type is null
_NAMES = pa.array([*PRECIP_TYPES.values(), None], pa.string())  # the last one is for codes the table does not have

#: the code of each NCEP flag, from the least to the most severe (a later one overrides an earlier one)
_FLAG_CODES = {"rain": 1, "snow": 5, "ice_pellets": 8, "freezing_rain": 3}
_MIXTURE = 7

_PAIR_COLUMNS = ("message_id", "shortName", "parameterId")
_TYPE_COLUMNS = ("precip_type", "precip_type_name")
_WATER_FACTORS = {"m": 1.0, "kg m**-2": 1e-3, "mm": 1e-3}
#: the units of the snowfall fields of the table (a table has no units), by paramId
_SNOWFALL_UNITS = {144: "m", 228144: "kg m**-2"}
_DENSITY_OF_WATER = 1000.0  # kg m**-3

Parts = dict[str, tuple[pa.Table, str | None]]


# ---------------------------------------------------------------------------------------------------------------------
# The maths


def snow_to_liquid_ratio(temperature: Any) -> pa.Array:
    """
    The snow-to-liquid ratio of new snow from the air temperature in K: the density of water over the density of
    fresh snow, ``1000 / (67.92 + 51.25 * exp(T / 2.59))`` with ``T`` the temperature in degC, taken as at most 0 (so
    the ratio does not fall below its value at 0 degC, about 8.4).

    The snow density is the fit of Hedstrom and Pomeroy (1998, Hydrological Processes 12, 1611-1625) to fresh snow
    observations, used by many snow models: about 8.4 at 0 degC, 13.3 at -5, 14.5 at -10 and 14.7 below -20. It is a
    simple approximation: the observed ratio also depends on wind, humidity and the temperature aloft. A null
    temperature gives null.
    """
    t = _as_float_array(temperature)
    celsius = pc.subtract(t, 273.15)
    celsius = pc.if_else(pc.greater(celsius, 0.0), 0.0, celsius)  # (min_element_wise would turn a null into 0)
    density = pc.add(pc.multiply(pc.exp(pc.divide(celsius, 2.59)), 51.25), 67.92)
    return pc.divide(_DENSITY_OF_WATER, density)


def _type_from_flags(flags: dict[str, pa.Array], threshold: float, mixture: bool) -> pa.Array:
    """The code of table 4.201 of the flags (by role, float arrays); null where a flag is null or NaN."""
    n = len(next(iter(flags.values())))
    code = pa.array([0] * n, pa.int64())
    is_set: dict[str, Any] = {}
    unknown: Any = pa.array([False] * n)
    for role in _FLAG_CODES:
        if role in flags:
            values = flags[role]
            is_set[role] = pc.fill_null(pc.greater_equal(values, threshold), False)
            unknown = pc.or_(unknown, pc.or_(pc.is_null(values), pc.is_nan(pc.fill_null(values, 0.0))))
    for role, value in _FLAG_CODES.items():  # least to most severe: a later flag overrides
        if role in is_set:
            code = pc.if_else(is_set[role], value, code)
    if mixture and "rain" in is_set and "snow" in is_set:
        severe = pa.array([False] * n)
        for role in ("freezing_rain", "ice_pellets"):
            if role in is_set:
                severe = pc.or_(severe, is_set[role])
        both = pc.and_(pc.and_(is_set["rain"], is_set["snow"]), pc.invert(severe))
        code = pc.if_else(both, _MIXTURE, code)
    return pc.if_else(unknown, pa.scalar(None, pa.int64()), code)


def _type_from_code(values: pa.Array) -> pa.Array:
    """The code of a code field (float): rounded half to even, null where null, NaN or 255 (missing)."""
    values = _as_float_array(values)
    values = pc.if_else(pc.is_nan(pc.fill_null(values, 0.0)), pa.scalar(None, pa.float64()), values)
    codes = pc.round(values).cast(pa.int64())
    return pc.if_else(pc.equal(codes, _MISSING_CODE), pa.scalar(None, pa.int64()), codes)


def _names_of(codes: pa.Array) -> pa.Array:
    known = pc.and_(pc.greater_equal(codes, 0), pc.less_equal(codes, max(PRECIP_TYPES)))
    index = pc.if_else(known, codes, len(PRECIP_TYPES))
    return pc.take(_NAMES, pc.fill_null(index, len(PRECIP_TYPES))).cast(pa.string())


# ---------------------------------------------------------------------------------------------------------------------
# Pairing


def _identity(table: pa.Table, value_name: str) -> pa.Table:
    return table.drop_columns([c for c in (*_PAIR_COLUMNS, value_name) if c in table.column_names])


def _values(table: pa.Table) -> tuple[str, pa.Array]:
    name = next(n for n in _names.VALUE_COLUMNS if n in table.column_names)
    return name, _as_float_array(table[name])


def _join(parts: Parts, first: str, windows: bool, levels: bool = True) -> tuple[pa.Table, dict[str, pa.Array]]:
    """The identity columns of the field of role ``first`` and the values of every role, after checking that the
    fields are on the same points (the same columns, ``startStep`` too if ``windows``)."""
    base_table = parts[first][0]
    value_name = next(n for n in _names.VALUE_COLUMNS if n in base_table.column_names)
    base = _identity(base_table, value_name)
    values: dict[str, pa.Array] = {}
    for role, (table, _) in parts.items():
        name, array = _values(table)
        if table.num_rows != base.num_rows:
            raise ValueError(
                f"the {first!r} and {role!r} fields have {base.num_rows} and {table.num_rows} rows: they are not on "
                "the same points"
            )
        values[role] = array
        if role == first:
            continue
        other = _identity(table, name)
        for column in base.column_names:
            if (column == "startStep" and not windows) or (column in ("level", "typeOfLevel") and not levels) or column == "derived":
                continue
            if column not in other.column_names:
                continue
            a, b = _plain(base[column]), _plain(other[column])
            same = pc.or_(pc.and_(pc.is_null(a), pc.is_null(b)), pc.fill_null(pc.equal(a, b), False))
            if not pc.all(same).as_py():
                raise ValueError(
                    f"the {first!r} and {role!r} fields are not on the same points or windows: column {column!r} "
                    "differs"
                )
    return base, values


def _pair_fields(
    reader: Any,
    variables: dict[str, str],
    complete: Callable[[set[str]], bool],
    exclusive: tuple[frozenset[str], ...],
    max_workers: int | None,
    with_locations: bool | None,
    what: str,
    levels: bool = True,
) -> Iterator[Parts]:
    """The fields of a reader grouped by (level, level type, valid time, step, member, grid): each group is yielded as
    soon as ``complete(roles seen)``, and released. Raises for a role seen twice in a group, for roles of two
    ``exclusive`` sets, and for groups left incomplete at the end."""
    if not (hasattr(reader, "map") and hasattr(reader, "_field_table")):
        raise TypeError(f"{what}() takes a reader or a pyarrow.Table, not {type(reader).__name__}")
    use_locations = reader._selects_points() if with_locations is None else with_locations
    by_variable = {v: r for r, v in variables.items()}

    def read(field: Any) -> tuple[Any, str, pa.Table, str | None] | None:
        role = by_variable.get(field.variable)
        if role is None:
            return None
        table = reader._field_table(field, use_locations)
        if "member" not in table.column_names:
            member = pa.array([field.member] * table.num_rows, pa.int64())
            position = table.column_names.index("datetime") + 1 if "datetime" in table.column_names else table.num_columns
            table = table.add_column(position, "member", member)
        level, level_type = (field.level, field.level_type) if levels else (None, None)
        key = (level, level_type, field.valid_time, field.step, field.member, field.grid_id)
        return key, role, table, field.units

    pending: dict[Any, Parts] = {}
    seen: set[str] = set()
    emitted = 0
    for item in reader.map(read, ordered=True, max_workers=max_workers):
        if item is None:
            continue
        key, role, table, units = item
        seen.add(role)
        if sum(1 for group in exclusive if group & seen) > 1:
            raise ValueError(
                f"the data has the fields of two encodings ({', '.join(sorted(seen))}): name one of them with "
                "encoding="
            )
        group = pending.setdefault(key, {})
        if role in group:
            raise ValueError(
                f"several {variables[role]!r} fields have the same level, level type, time, step, member and grid "
                f"{key[:5]}: the pairing is ambiguous"
            )
        group[role] = (table, units)
        if complete(set(group)):
            del pending[key]
            emitted += 1
            yield group
    if pending:
        shown = "; ".join(
            f"{', '.join(variables[r] for r in sorted(group))} at {key[:5]} lack the others" for key, group in list(pending.items())[:5]
        )
        raise ValueError(f"fields without all their partners (level, level type, time, step, member): {shown}")
    if not emitted:
        raise ValueError(f"no {', '.join(repr(v) for v in variables.values())} field found")


def _pair_table(
    table: pa.Table,
    variables: dict[str, str],
    complete: Callable[[set[str]], bool],
    what: str,
    levels: bool = True,
) -> Iterator[Parts]:
    """The groups of the fields of a table (as ``_pair_fields``)."""
    table = _variables.strip(table)
    names = table.column_names
    value_name = next((n for n in _names.VALUE_COLUMNS if n in names), None)
    missing = [n for n in ("message_id", "shortName") if n not in names]
    if value_name is None or missing:
        raise ValueError(
            f"the table needs the columns of to_table: message_id, shortName and Values (or value), it has {names}"
        )
    short = _plain(table["shortName"])
    found: dict[str, tuple[pa.Table, dict[Any, tuple[int, int]]]] = {}
    for role, variable in variables.items():
        rows = table.filter(pc.equal(short, variable))
        if rows.num_rows:
            found[role] = _fields_of(rows, variable, levels)
    if not found:
        raise ValueError(f"the data has no {', '.join(repr(v) for v in variables.values())} field")
    keys: dict[Any, None] = {}
    for _, (_, by_key) in found.items():
        keys.update(dict.fromkeys(by_key))
    for key in keys:
        group: Parts = {}
        for role, (rows, by_key) in found.items():
            if key in by_key:
                start, count = by_key[key]
                part = rows.slice(start, count)
                units = _SNOWFALL_UNITS.get(part["parameterId"][0].as_py()) if "parameterId" in names else None
                group[role] = (part, units)
        if not complete(set(group)):
            lacking = ", ".join(variables[r] for r in variables if r not in group)
            raise ValueError(
                f"the fields at {', '.join(_key_columns(table, levels))} {key} have no {lacking}: the fields are not all "
                "there (missing from the table, or to be left out with None)"
            )
        yield group


def _key_columns(table: pa.Table, levels: bool = True) -> list[str]:
    wanted = ("step", "level", "typeOfLevel", "datetime", "member") if levels else ("step", "datetime", "member")
    return [c for c in wanted if c in table.column_names]


def _fields_of(table: pa.Table, variable: str, levels: bool) -> tuple[pa.Table, dict[Any, tuple[int, int]]]:
    """The rows of a variable ordered by message_id and the (start, count) of each field, by its key (the rows of a
    field are contiguous)."""
    table = table.take(pc.sort_indices(table, sort_keys=[("message_id", "ascending")]))
    ids = table["message_id"].combine_chunks()
    n = len(ids)
    changes = pc.indices_nonzero(pc.not_equal(ids.slice(1), ids.slice(0, max(n - 1, 0)))).to_pylist() if n else []
    starts = [0, *(i + 1 for i in changes)] if n else []
    counts = [b - a for a, b in zip(starts, [*starts[1:], n])]
    keys = _key_columns(table, levels)
    firsts = table.select(keys).take(pa.array(starts, pa.int64())).to_pydict() if keys else {}
    found: dict[Any, tuple[int, int]] = {}
    for i, (start, count) in enumerate(zip(starts, counts)):
        key = tuple(firsts[k][i] for k in keys)
        if key in found:
            raise ValueError(
                f"several {variable!r} fields have the same {', '.join(keys)} {key}: the pairing is ambiguous (an "
                "ensemble needs a `member` column; read it through a reader, or add the column)"
            )
        found[key] = (start, count)
    return table, found


# ---------------------------------------------------------------------------------------------------------------------
# Precipitation type


def _flag_roles(rain: str | None, snow: str | None, freezing_rain: str | None, ice_pellets: str | None) -> dict[str, str]:
    roles = {
        r: v
        for r, v in (("rain", rain), ("snow", snow), ("freezing_rain", freezing_rain), ("ice_pellets", ice_pellets))
        if v is not None
    }
    if not roles:
        raise ValueError("at least one of the flags rain, snow, freezing_rain and ice_pellets is needed")
    if len(set(roles.values())) != len(roles):
        raise ValueError("the flags must be different variables")
    return roles


def _type_plan(
    encoding: str, code: str, roles: dict[str, str], threshold: float
) -> tuple[dict[str, str], Callable[[set[str]], bool], tuple[frozenset[str], ...]]:
    """The roles (and variables) to read, when a group of them is complete, and the encodings which exclude each other."""
    if encoding not in ("auto", "code", "flags"):
        raise ValueError(f"encoding must be 'auto', 'code' or 'flags', not {encoding!r}")
    if isinstance(threshold, bool) or not isinstance(threshold, (int, float)) or not 0 < threshold <= 1:
        raise ValueError(f"threshold must be a number in (0, 1], not {threshold!r}")
    flags = frozenset(roles)
    variables: dict[str, str] = {}
    if encoding in ("auto", "code"):
        variables["code"] = code
    if encoding in ("auto", "flags"):
        variables.update(roles)
    if len(set(variables.values())) != len(variables):
        raise ValueError("the code and the flags must be different variables")
    return variables, _type_complete(variables), (frozenset({"code"}), flags)


def _type_complete(variables: dict[str, str]) -> Callable[[set[str]], bool]:
    flags = frozenset(variables) - {"code"}
    return lambda have: "code" in have or (bool(flags) and flags <= have)


def _type_table(parts: Parts, threshold: float, mixture: bool, windows: bool = True) -> pa.Table:
    if "code" in parts:
        base, values = _join(parts, "code", windows)
        codes = _type_from_code(values["code"])
    else:
        first = next(iter(parts))
        base, values = _join(parts, first, windows)
        codes = _type_from_flags(values, threshold, mixture)
    return base.append_column("precip_type", codes).append_column("precip_type_name", _names_of(codes))


def precip_type(
    source: Any,
    *,
    encoding: Literal["auto", "code", "flags"] = "auto",
    code: str = "ptype",
    rain: str | None = "crain",
    snow: str | None = "csnow",
    freezing_rain: str | None = "cfrzr",
    ice_pellets: str | None = "cicep",
    threshold: float = 0.5,
    mixture: bool = False,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> pa.Table:
    """
    The precipitation type on the scale of GRIB2 code table 4.201, from ECMWF's code field or NCEP's flags.

    Parameters
    ----------
    source : reader or pyarrow.Table
        A `GribReader` / `ZarrReader` (not modified: set ``where`` / ``with_locations`` / ``with_shapes`` on it
        beforehand; other fields are never decoded; see `precip_type_fields` to stream), or a long table as
        returned by ``to_table``.
    encoding : "auto", "code" or "flags", default "auto"
        ``"code"``: a field of codes of table 4.201, ECMWF ``ptype``. ``"flags"``: the NCEP flags. ``"auto"``: whichever
        the source has; a source with both raises.
    code : str, default "ptype"
        The variable of the code field.
    rain, snow, freezing_rain, ice_pellets : str or None
        The variables of the flags (``crain``, ``csnow``, ``cfrzr``, ``cicep``). Pass ``None`` for a flag the source
        does not have (it is then never set); every other flag must be present for each field.
    threshold : float, default 0.5
        A flag is set where it is at least this. NCEP flags averaged over a window are fractions of the time the
        type fell: 0.5 asks for the type for at least half of the window. Two flags can both be set (two at exactly 0.5,
        or any flags of 0 / 1 data): the most severe wins. A lower threshold lets the rarer, more severe types win.
    mixture : bool, default False
        Where rain and snow are both set and no more severe type is, give 7 (mixture of rain and snow) instead of
        snow (flags only).
    max_workers, with_locations, names, longitudes
        As for `wind`.

    Returns
    -------
    pyarrow.Table
        One row per grid point (or location / shape cell) of every (level, time, step, member): the columns of
        ``to_table`` other than ``message_id``, ``shortName``, ``parameterId`` and the value (``startStep`` is
        that of the first field), then ``precip_type`` (int64, the code) and ``precip_type_name`` (string).
        From flags: freezing rain (3), ice pellets (8), snow (5), rain (1), in that order of severity, else 0 (no
        precipitation); null where any flag is null or NaN. From a code field: the code rounded to the nearest
        whole number (half to even: 2.5 gives 2), null where it is missing (null, NaN or 255); a code the table does not have keeps its number with a null name.

    Raises
    ------
    ValueError
        If no field is found, flags do not all come with every time / member, two fields have the same level /
        time / member, the flags are not on the same points or in the same window, or the source has both encodings.

    Notes
    -----
    The codes ECMWF ``ptype`` produces are 0, 1, 3, 5, 6, 7, 8, 11 and 12 (instantaneous, or the most frequent or
    most severe type of the preceding hours in the "(most severe) in the last 3 hours" parameters, which have their
    own names and are named with ``code=``). The NCEP flags are 0 / 1, or fractions of the window of a time average
    (``0-3`` in GEFS). With flags no precipitation is not told from missing data: a point where nothing is set is 0
    whether it was dry or the flags were just not forecast to be set. Mask by the precipitation of the window
    yourself (join the de-accumulated ``tp``) to tell a dry point from drizzle.
    """
    variables, _, _ = _type_plan(encoding, code, _flag_roles(rain, snow, freezing_rain, ice_pellets), threshold)
    if isinstance(source, pa.Table):
        variables = _present(source, variables, encoding)
        pairs = _pair_table(source, variables, _type_complete(variables), "precip_type")
        return pa.concat_tables([_type_table(p, threshold, mixture) for p in pairs])
    tables = list(
        precip_type_fields(
            source, encoding=encoding, code=code, rain=rain, snow=snow, freezing_rain=freezing_rain,
            ice_pellets=ice_pellets, threshold=threshold, mixture=mixture, max_workers=max_workers,
            with_locations=with_locations, names=names, longitudes=longitudes,
        )  # fmt: skip
    )
    return pa.concat_tables(tables)


def _present(table: pa.Table, variables: dict[str, str], encoding: str) -> dict[str, str]:
    """The roles of a table: with ``encoding="auto"`` those of the encoding the table has."""
    if encoding != "auto":
        return variables
    if "shortName" not in table.column_names:
        raise ValueError("the table needs the columns of to_table: message_id, shortName and Values (or value)")
    have = set(pc.unique(_plain(table["shortName"])).to_pylist())
    coded = variables["code"] in have
    flagged = any(v in have for r, v in variables.items() if r != "code")
    if coded and flagged:
        raise ValueError(
            f"the table has both {variables['code']!r} and flags: name an encoding with encoding='code' or 'flags'"
        )
    if coded:
        return {"code": variables["code"]}
    return {r: v for r, v in variables.items() if r != "code"}


def precip_type_fields(
    reader: Any,
    *,
    encoding: Literal["auto", "code", "flags"] = "auto",
    code: str = "ptype",
    rain: str | None = "crain",
    snow: str | None = "csnow",
    freezing_rain: str | None = "cfrzr",
    ice_pellets: str | None = "cicep",
    threshold: float = 0.5,
    mixture: bool = False,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> Iterator[pa.Table]:
    """
    Streams `precip_type` of a reader: one table per code field, or per set of flags of one level / time / step /
    member, as soon as the last flag arrives (the flags are released after: the memory is the unmatched fields,
    about three when the flags are adjacent in the file, as in GFS and GEFS). The arguments are those of
    `precip_type`.

    Raises
    ------
    ValueError
        When the iteration reaches it: as for `precip_type`; pairs yielded before the error stay valid.
    """
    variables, done, exclusive = _type_plan(
        encoding, code, _flag_roles(rain, snow, freezing_rain, ice_pellets), threshold
    )
    naming = _names.resolve(names, reader)
    lons = _longitudes.resolve(longitudes, reader)
    for parts in _pair_fields(reader, variables, done, exclusive, max_workers, with_locations, "precip_type_fields"):
        yield _names.apply(_type_table(parts, threshold, mixture), naming, lons)


# ---------------------------------------------------------------------------------------------------------------------
# Snowfall


def _check_ratio(ratio: Any) -> None:
    if ratio == "temperature":
        return
    if isinstance(ratio, bool) or not isinstance(ratio, (int, float)) or not math.isfinite(ratio) or ratio <= 0:
        raise ValueError(f"ratio must be a positive number or 'temperature', not {ratio!r}")


def _water_units(declared: str | None, found: str | None, variable: str) -> str:
    units = declared if declared is not None else found
    if units is None or units not in _WATER_FACTORS and not units.startswith("m of water"):
        raise ValueError(
            f"the units of {variable!r} are {units!r}: pass water_units='m' (ECMWF, metres of water equivalent) or "
            "'kg m**-2' / 'mm' (NCEP, WMO); a rate has to be multiplied by its window first"
        )
    return "m" if units.startswith("m of water") else units


def _depth_table(
    parts: Parts, ratio: Any, snowfall: str, water_units: str | None, temperature_units: str
) -> pa.Table:
    base, values = _join(parts, "snowfall", False, levels=False)
    units = _water_units(water_units, parts["snowfall"][1], snowfall)
    water_m = pc.multiply(values["snowfall"], _WATER_FACTORS[units])
    if ratio == "temperature":
        kelvin = values["temperature"]
        if temperature_units == "degC":
            kelvin = pc.add(kelvin, 273.15)
        factor = snow_to_liquid_ratio(kelvin)
    else:
        factor = float(ratio)
    depth = pc.multiply(water_m, factor)
    depth = pc.if_else(pc.is_nan(pc.fill_null(depth, 0.0)), pa.scalar(None, pa.float64()), depth)  # NaN -> null
    return base.append_column("snow_depth", depth)


def _depth_plan(
    snowfall: str, ratio: Any, temperature: str, temperature_units: str, water_units: str | None
) -> tuple[dict[str, str], Callable[[set[str]], bool]]:
    _check_ratio(ratio)
    if temperature_units not in ("K", "degC"):
        raise ValueError(f"temperature_units must be 'K' or 'degC', not {temperature_units!r}")
    if water_units is not None and water_units not in _WATER_FACTORS:
        raise ValueError(f"water_units must be 'm', 'kg m**-2' or 'mm', not {water_units!r}")
    variables = {"snowfall": snowfall}
    if ratio == "temperature":
        if temperature == snowfall:
            raise ValueError("snowfall and temperature must be different variables")
        variables["temperature"] = temperature
    needed = set(variables)
    return variables, lambda have: needed <= have


def snow_depth(
    source: Any,
    snowfall: str = "sf",
    *,
    ratio: float | Literal["temperature"] = 10.0,
    temperature: str = "2t",
    temperature_units: Literal["K", "degC"] = "K",
    water_units: Literal["m", "kg m**-2", "mm"] | None = None,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> pa.Table:
    """
    The depth of new snow from the water equivalent of a snowfall amount, ``snow_depth = water equivalent x ratio``.

    Parameters
    ----------
    source : reader or pyarrow.Table
        As for `precip_type`. The snowfall fields must be *amounts over a window*: ECMWF ``sf`` is accumulated from
        the start of the run, so de-accumulate it first (``reader.with_derived(deaccumulated("sf", interval=1),
        original="drop")``); an NCEP snowfall bucket is already one. Fields other than the snowfall (and the
        temperature) are never decoded.
    snowfall : str, default "sf"
        The variable of the water equivalent of the snowfall.
    ratio : float or "temperature", default 10.0
        The snow-to-liquid ratio: a fixed one (10 cm of snow per cm of water, the common rule of thumb), or
        ``"temperature"`` for `snow_to_liquid_ratio` of the temperature field at the end of the window (a crude
        choice for a long window: use short ones).
    temperature : str, default "2t"
        The variable of the temperature of ``ratio="temperature"`` (the same level, time, step and member).
    temperature_units : "K" or "degC", default "K"
    water_units : "m", "kg m**-2" or "mm", optional
        The units of the snowfall (1 kg m**-2 is 1 mm of water). By default those of a reader's field (``m of water
        equivalent`` for ECMWF ``sf``, ``kg m**-2`` for NCEP); a table has no units, so they come from the ``parameterId``
        (144: m; 228144: kg m**-2) and anything else needs this argument.
    max_workers, with_locations, names, longitudes
        As for `wind`.

    Returns
    -------
    pyarrow.Table
        The columns of ``to_table`` other than ``message_id``, ``shortName``, ``parameterId`` and the value, then
        ``snow_depth``, the depth of new snow in metres (float64), null where an input is null or NaN.

    Raises
    ------
    ValueError
        If no snowfall field is found, the units are unknown or not an amount, a snowfall field has no temperature
        field (or the reverse), or the fields are not on the same points.

    Notes
    -----
    This is the depth of the snow that fell, not the depth of the snow cover (ECMWF ``sde``), which also melts and
    settles. The fixed 10:1 ratio is a rule of thumb: fresh snow is anything from 5:1 (wet) to 20:1 and more
    (cold, dry).
    """
    variables, complete = _depth_plan(snowfall, ratio, temperature, temperature_units, water_units)
    if isinstance(source, pa.Table):
        tables = [
            _depth_table(p, ratio, snowfall, water_units, temperature_units)
            for p in _pair_table(source, variables, complete, "snow_depth", levels=False)
        ]
        return pa.concat_tables(tables)
    tables = list(
        snow_depth_fields(
            source, snowfall, ratio=ratio, temperature=temperature, temperature_units=temperature_units,
            water_units=water_units, max_workers=max_workers, with_locations=with_locations, names=names,
            longitudes=longitudes,
        )  # fmt: skip
    )
    return pa.concat_tables(tables)


def snow_depth_fields(
    reader: Any,
    snowfall: str = "sf",
    *,
    ratio: float | Literal["temperature"] = 10.0,
    temperature: str = "2t",
    temperature_units: Literal["K", "degC"] = "K",
    water_units: Literal["m", "kg m**-2", "mm"] | None = None,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> Iterator[pa.Table]:
    """Streams `snow_depth` of a reader: one table per snowfall field (with a fixed ratio) or per snowfall and
    temperature pair, released after it is yielded. The arguments are those of `snow_depth`."""
    variables, complete = _depth_plan(snowfall, ratio, temperature, temperature_units, water_units)
    naming = _names.resolve(names, reader)
    lons = _longitudes.resolve(longitudes, reader)
    for parts in _pair_fields(
        reader, variables, complete, (), max_workers, with_locations, "snow_depth_fields", levels=False
    ):
        yield _names.apply(_depth_table(parts, ratio, snowfall, water_units, temperature_units), naming, lons)
