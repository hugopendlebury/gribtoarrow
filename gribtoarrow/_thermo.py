"""Relative humidity and dewpoint (#54): variables computed from several variables at the same point and time.

Saturation vapour pressure
--------------------------
The formula is the one of the IFS (ECMWF, IFS documentation Cy47r3 Part IV, section 12.6.2, eq. 12.13 and 12.14),
Tetens' form with Buck's (1981) coefficients::

    es(T) = a1 * exp(a3 * (T - T0) / (T - a4))      a1 = 611.21 Pa, T0 = 273.16 K
    over water: a3 = 17.502, a4 = 32.19 K           over ice: a3 = 22.587, a4 = -0.7 K

and the IFS's mixed phase, ``alpha * es_water + (1 - alpha) * es_ice`` with ``alpha = ((T - 250.16) / (T0 -
250.16))**2`` between 250.16 K and T0 (water above, ice below). Relative humidity is relative to one of these
(``phase=``); the dewpoint is always relative to water (it is the temperature at which ``es_water`` is the vapour
pressure), so ``dewpoint`` inverts the water formula.

The vapour pressure of a specific humidity ``q`` at pressure ``p`` is ``e = q p / (eps + (1 - eps) q)`` with ``eps =
R_dry / R_vap = 287.0597 / 461.5250`` (the IFS constants).
"""

from __future__ import annotations

import math
from collections.abc import Callable, Iterator
from typing import Any, Literal

import pyarrow as pa
import pyarrow.compute as _pc

from . import _longitudes, _names
from ._precip import Parts, _join, _pair_fields, _pair_table
from ._wind import _as_float_array, _plain

#: pyarrow.compute functions are generated at import time, which the type checkers can not see
pc: Any = _pc

__all__ = [
    "dewpoint",
    "dewpoint_fields",
    "dewpoint_from_relative_humidity",
    "relative_humidity",
    "relative_humidity_fields",
    "relative_humidity_from_dewpoint",
    "saturation_vapour_pressure",
    "vapour_pressure_from_specific_humidity",
]

Phase = Literal["water", "ice", "mixed"]

_A1 = 611.21  # Pa
_T0 = 273.16  # K
_T_ICE = 250.16  # K: below it the mixed phase is ice
_WATER = (17.502, 32.19)  # a3, a4 (K)
_ICE = (22.587, -0.7)
_EPSILON = 287.0597 / 461.5250  # R_dry / R_vap

_TEMPERATURE_OFFSETS = {
    "K": 0.0,
    "degC": 273.15,
    "C": 273.15,
    "deg C": 273.15,
    "°C": 273.15,
}
_PRESSURE_FACTORS = {"Pa": 1.0, "hPa": 100.0, "mb": 100.0, "millibar": 100.0}
#: the units of the level of each pressure level type
_LEVEL_PRESSURE = {"isobaricInhPa": "hPa", "isobaricInPa": "Pa"}
_NULL = pa.scalar(None, pa.float64())


# ---------------------------------------------------------------------------------------------------------------------
# The maths


def _check_phase(phase: str) -> None:
    if phase not in ("water", "ice", "mixed"):
        raise ValueError(f"phase must be 'water', 'ice' or 'mixed', not {phase!r}")


def _tetens(t: pa.Array, coefficients: tuple[float, float]) -> pa.Array:
    a3, a4 = coefficients
    return pc.multiply(
        pc.exp(pc.divide(pc.multiply(pc.subtract(t, _T0), a3), pc.subtract(t, a4))), _A1
    )


def _no_nan(values: pa.Array) -> pa.Array:
    """NaN (and +-inf) -> null."""
    finite = pc.is_finite(pc.fill_null(values, 0.0))
    return pc.if_else(finite, values, _NULL)


def saturation_vapour_pressure(temperature: Any, *, phase: Phase = "water") -> pa.Array:
    """
    The saturation vapour pressure in Pa at a temperature in K, over water, over ice or of the IFS's mixed phase (see
    the module notes for the formula).

    Parameters
    ----------
    temperature
        In K (pyarrow arrays / chunked arrays, numpy arrays or lists).
    phase : "water", "ice" or "mixed", default "water"
        ``"mixed"``: water above 273.16 K, ice below 250.16 K and a quadratic blend between, as the IFS.

    Returns
    -------
    pyarrow.Array
        float64, null where the temperature is null or NaN.
    """
    _check_phase(phase)
    t = _no_nan(_as_float_array(temperature))
    if phase == "water":
        return _tetens(t, _WATER)
    if phase == "ice":
        return _tetens(t, _ICE)
    alpha = pc.power(pc.divide(pc.subtract(t, _T_ICE), _T0 - _T_ICE), 2.0)
    alpha = pc.if_else(
        pc.less_equal(t, _T_ICE), 0.0, pc.if_else(pc.greater_equal(t, _T0), 1.0, alpha)
    )
    water, ice = _tetens(t, _WATER), _tetens(t, _ICE)
    return pc.add(pc.multiply(alpha, water), pc.multiply(pc.subtract(1.0, alpha), ice))


def _dewpoint_of(vapour_pressure: pa.Array) -> pa.Array:
    """The inverse of ``es_water``: the dewpoint in K of a vapour pressure in Pa; null where it is not positive."""
    e = _no_nan(vapour_pressure)
    positive = pc.greater(e, 0.0)
    log = pc.ln(pc.if_else(positive, e, 1.0))
    ratio = pc.subtract(log, math.log(_A1))
    a3, a4 = _WATER
    td = pc.divide(
        pc.subtract(pc.multiply(ratio, a4), a3 * _T0), pc.subtract(ratio, a3)
    )
    return pc.if_else(positive, td, _NULL)


def relative_humidity_from_dewpoint(
    temperature: Any, dewpoint: Any, *, phase: Phase = "water"
) -> pa.Array:
    """
    The relative humidity in % of a temperature and a dewpoint, both in K: ``100 es_water(Td) / es(T)``, with
    ``es`` over water, ice or of the mixed phase (``phase``).

    It is not limited to 100: a dewpoint above the temperature (which interpolated or post-processed data can have),
    or over ice below 0 degC, gives more. Null where an input is null or NaN.
    """
    t, td = _as_float_array(temperature), _as_float_array(dewpoint)
    if len(t) != len(td):
        raise ValueError(
            f"temperature and dewpoint have different lengths ({len(t)} and {len(td)})"
        )
    e = saturation_vapour_pressure(td, phase="water")
    return _no_nan(
        pc.multiply(pc.divide(e, saturation_vapour_pressure(t, phase=phase)), 100.0)
    )


def dewpoint_from_relative_humidity(
    temperature: Any, relative_humidity: Any, *, phase: Phase = "water"
) -> pa.Array:
    """
    The dewpoint in K of a temperature in K and a relative humidity in %, relative to water, ice or the mixed phase
    (``phase``: what the relative humidity is relative to; NCEP and ECMWF pressure level ``r`` are mixed below 0
    degC): the inverse of `relative_humidity_from_dewpoint`.

    Null where an input is null or NaN, or the relative humidity is not positive (the dewpoint of dry air is not
    defined).
    """
    t, rh = _as_float_array(temperature), _as_float_array(relative_humidity)
    if len(t) != len(rh):
        raise ValueError(
            f"temperature and relative_humidity have different lengths ({len(t)} and {len(rh)})"
        )
    e = pc.multiply(saturation_vapour_pressure(t, phase=phase), pc.divide(rh, 100.0))
    return _dewpoint_of(e)


def vapour_pressure_from_specific_humidity(
    specific_humidity: Any, pressure: Any
) -> pa.Array:
    """
    The vapour pressure in Pa of a specific humidity in kg kg**-1 at a pressure in Pa, ``q p / (eps + (1 - eps)
    q)`` with ``eps = R_dry / R_vap``. Null where an input is null or NaN.
    """
    q, p = _as_float_array(specific_humidity), _as_float_array(pressure)
    if len(q) != len(p):
        raise ValueError(
            f"specific_humidity and pressure have different lengths ({len(q)} and {len(p)})"
        )
    return _no_nan(
        pc.divide(pc.multiply(q, p), pc.add(pc.multiply(q, 1.0 - _EPSILON), _EPSILON))
    )


# ---------------------------------------------------------------------------------------------------------------------
# Units


def _kelvin(
    values: pa.Array, declared: str | None, found: str | None, variable: str
) -> pa.Array:
    units = declared if declared is not None else (found or "K")
    if units not in _TEMPERATURE_OFFSETS:
        raise ValueError(
            f"the units of {variable!r} are {units!r}: pass temperature_units='K' or 'degC'"
        )
    offset = _TEMPERATURE_OFFSETS[units]
    return pc.add(values, offset) if offset else values


def _pascals(values: pa.Array, units: str | None, variable: str) -> pa.Array:
    units = units or "Pa"
    if units not in _PRESSURE_FACTORS:
        raise ValueError(
            f"the units of the pressure {variable!r} are {units!r}: pass pressure_units='Pa' or 'hPa'"
        )
    factor = _PRESSURE_FACTORS[units]
    return pc.multiply(values, factor) if factor != 1.0 else values


def _level_pressure(base: pa.Table, declared: str | None) -> pa.Array:
    """The pressure in Pa of each row from its ``level`` and ``typeOfLevel`` (``pressure="level"``)."""
    if "level" not in base.column_names:
        raise ValueError(
            "pressure='level' needs a 'level' column: name a pressure field with pressure="
        )
    level = _as_float_array(base["level"])
    if declared is not None:
        return _pascals(level, declared, "level")
    kinds_column = (
        _plain(base["typeOfLevel"]).combine_chunks()
        if "typeOfLevel" in base.column_names
        else None
    )
    kinds = (
        set(pc.unique(kinds_column).to_pylist()) if kinds_column is not None else {None}
    )
    unknown = kinds - set(_LEVEL_PRESSURE)
    if unknown:
        raise ValueError(
            f"pressure='level' needs pressure levels (isobaricInhPa or isobaricInPa), not {sorted(map(str, unknown))}: "
            "pass pressure_units='hPa' or 'Pa' if the levels are pressures, or name a pressure field with pressure="
        )
    factor = pa.array(
        [_PRESSURE_FACTORS[_LEVEL_PRESSURE[k]] for k in _LEVEL_PRESSURE], pa.float64()
    )
    index = pc.index_in(kinds_column, value_set=pa.array(list(_LEVEL_PRESSURE)))
    return pc.multiply(level, pc.take(factor, index))


# ---------------------------------------------------------------------------------------------------------------------
# Plans: the roles to read and how to compute the result of a group


class _Plan:
    def __init__(
        self,
        variables: dict[str, str],
        levels: bool,
        compute: Callable[[Parts], pa.Table],
    ) -> None:
        self.variables = variables
        self.levels = levels
        self.compute = compute
        needed = set(variables)
        self.complete: Callable[[set[str]], bool] = lambda have: needed <= have
        if len(set(variables.values())) != len(variables):
            raise ValueError(f"the variables must all be different, not {variables}")


def _check_units(temperature_units: str | None, pressure_units: str | None) -> None:
    if temperature_units is not None and temperature_units not in ("K", "degC"):
        raise ValueError(
            f"temperature_units must be 'K' or 'degC', not {temperature_units!r}"
        )
    if pressure_units is not None and pressure_units not in ("Pa", "hPa"):
        raise ValueError(
            f"pressure_units must be 'Pa' or 'hPa', not {pressure_units!r}"
        )


def _q_roles(specific_humidity: str, pressure: str) -> tuple[dict[str, str], bool]:
    """The roles of the specific humidity and the pressure, and whether the fields are paired by level."""
    variables = {"specific_humidity": specific_humidity}
    if pressure == "level":
        return variables, True
    variables["pressure"] = pressure
    return (
        variables,
        False,
    )  # a surface pressure goes with fields at another level (2 m)


def _vapour_pressure(
    parts: Parts,
    base: pa.Table,
    values: dict[str, pa.Array],
    pressure: str,
    pressure_units: str | None,
) -> pa.Array:
    if pressure == "level":
        p = _level_pressure(base, pressure_units)
    else:
        p = _pascals(
            values["pressure"], pressure_units or parts["pressure"][1], pressure
        )
    return vapour_pressure_from_specific_humidity(values["specific_humidity"], p)


def _rh_plan(
    temperature: str,
    dewpoint: str,
    specific_humidity: str | None,
    pressure: str,
    phase: Phase,
    temperature_units: str | None,
    pressure_units: str | None,
) -> _Plan:
    _check_phase(phase)
    _check_units(temperature_units, pressure_units)
    if specific_humidity is None:
        variables, levels = {"dewpoint": dewpoint}, True
    else:
        variables, levels = _q_roles(specific_humidity, pressure)
    variables = {"temperature": temperature, **variables}

    def compute(parts: Parts) -> pa.Table:
        base, values = _join(parts, "temperature", False, levels=levels)
        t = _kelvin(
            values["temperature"],
            temperature_units,
            parts["temperature"][1],
            temperature,
        )
        if specific_humidity is None:
            td = _kelvin(
                values["dewpoint"], temperature_units, parts["dewpoint"][1], dewpoint
            )
            e = saturation_vapour_pressure(td, phase="water")
        else:
            e = _vapour_pressure(parts, base, values, pressure, pressure_units)
        rh = _no_nan(
            pc.multiply(pc.divide(e, saturation_vapour_pressure(t, phase=phase)), 100.0)
        )
        return base.append_column("relative_humidity", rh)

    return _Plan(variables, levels, compute)


def _dewpoint_plan(
    temperature: str,
    relative_humidity: str,
    specific_humidity: str | None,
    pressure: str,
    phase: Phase,
    temperature_units: str | None,
    pressure_units: str | None,
) -> _Plan:
    _check_phase(phase)
    _check_units(temperature_units, pressure_units)
    if specific_humidity is None:
        variables, levels = (
            {"temperature": temperature, "relative_humidity": relative_humidity},
            True,
        )
    else:
        variables, levels = _q_roles(specific_humidity, pressure)
    first = next(iter(variables))

    def compute(parts: Parts) -> pa.Table:
        base, values = _join(parts, first, False, levels=levels)
        if specific_humidity is None:
            t = _kelvin(
                values["temperature"],
                temperature_units,
                parts["temperature"][1],
                temperature,
            )
            e = pc.multiply(
                saturation_vapour_pressure(t, phase=phase),
                pc.divide(values["relative_humidity"], 100.0),
            )
        else:
            e = _vapour_pressure(parts, base, values, pressure, pressure_units)
        return base.append_column("dewpoint", _dewpoint_of(e))

    return _Plan(variables, levels, compute)


def _run(
    source: Any,
    plan: _Plan,
    what: str,
    kwargs: dict[str, Any],
    fields: Callable[..., Iterator[pa.Table]],
) -> pa.Table:
    if isinstance(source, pa.Table):
        groups = _pair_table(
            source, plan.variables, plan.complete, what, levels=plan.levels
        )
        return pa.concat_tables([plan.compute(g) for g in groups])
    return pa.concat_tables(list(fields(source, **kwargs)))


def _stream(
    reader: Any,
    plan: _Plan,
    what: str,
    max_workers: int | None,
    with_locations: bool | None,
    names: _names.ColumnNames | None,
    longitudes: _longitudes.Longitudes | None,
) -> Iterator[pa.Table]:
    naming = _names.resolve(names)
    lons = _longitudes.resolve(longitudes)
    groups = _pair_fields(
        reader,
        plan.variables,
        plan.complete,
        (),
        max_workers,
        with_locations,
        what,
        levels=plan.levels,
    )
    for parts in groups:
        yield _names.apply(plan.compute(parts), naming, lons)


# ---------------------------------------------------------------------------------------------------------------------
# Relative humidity


def relative_humidity(
    source: Any,
    temperature: str = "2t",
    dewpoint: str = "2d",
    *,
    specific_humidity: str | None = None,
    pressure: str = "level",
    phase: Phase = "water",
    temperature_units: Literal["K", "degC"] | None = None,
    pressure_units: Literal["Pa", "hPa"] | None = None,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> pa.Table:
    """
    The relative humidity in % from the temperature and the dewpoint, or from the temperature, the specific humidity
    and the pressure.

    Parameters
    ----------
    source : reader or pyarrow.Table
        A `GribReader` / `ZarrReader` (not modified: set ``where`` / ``with_locations`` / ``with_shapes`` on it
        beforehand; other fields are never decoded; see `relative_humidity_fields` to stream), or a long table as
        returned by ``to_table``.
    temperature, dewpoint : str, default "2t" and "2d"
        The variables of the temperature and the dewpoint, paired by level, time, step and member (``t`` on
        pressure levels has no dewpoint: use ``specific_humidity``).
    specific_humidity : str, optional
        The variable of the specific humidity (kg kg**-1), e.g. ``"q"`` with ``temperature="t"``, instead of the
        dewpoint.
    pressure : str, default "level"
        With ``specific_humidity``: ``"level"`` for the pressure of the level (fields on ``isobaricInhPa`` /
        ``isobaricInPa`` levels), or the variable of a pressure field, e.g. ``"sp"`` (paired by time, step and
        member, not level: the surface pressure goes with 2 m fields).
    phase : "water", "ice" or "mixed", default "water"
        What the saturation is over (see `saturation_vapour_pressure`). WMO defines relative humidity over water;
        ECMWF and NCEP pressure level ``r`` use the mixed phase.
    temperature_units : "K" or "degC", optional
        Of the temperature and dewpoint fields. By default those of a reader's fields; a table has no units: K.
    pressure_units : "Pa" or "hPa", optional
        Of the pressure field (by default those of a reader's field, else Pa), or with ``pressure="level"`` of the
        level (by default from ``typeOfLevel``: hPa for ``isobaricInhPa``, Pa for ``isobaricInPa``; needed for a
        Zarr level coordinate named otherwise, e.g. ERA5's ``level``).
    max_workers, with_locations, names, longitudes
        As for `wind`.

    Returns
    -------
    pyarrow.Table
        One row per grid point (or location / shape cell) of every (level, time, step, member): the columns of
        ``to_table`` other than ``message_id``, ``shortName``, ``parameterId`` and the value (those of the temperature
        field), then ``relative_humidity`` (float64, %), null where an input is null or NaN. It is not limited to
        100 (see `relative_humidity_from_dewpoint`).

    Raises
    ------
    ValueError
        If no field is found, a field has no partner of the same level / time / step / member, two fields have the
        same, the fields are not on the same points, or the units or the levels are not known.
    """
    plan = _rh_plan(
        temperature,
        dewpoint,
        specific_humidity,
        pressure,
        phase,
        temperature_units,
        pressure_units,
    )
    kwargs = dict(
        temperature=temperature, dewpoint=dewpoint, specific_humidity=specific_humidity, pressure=pressure,
        phase=phase, temperature_units=temperature_units, pressure_units=pressure_units, max_workers=max_workers,
        with_locations=with_locations, names=names, longitudes=longitudes,
    )  # fmt: skip
    return _run(source, plan, "relative_humidity", kwargs, relative_humidity_fields)


def relative_humidity_fields(
    reader: Any,
    temperature: str = "2t",
    dewpoint: str = "2d",
    *,
    specific_humidity: str | None = None,
    pressure: str = "level",
    phase: Phase = "water",
    temperature_units: Literal["K", "degC"] | None = None,
    pressure_units: Literal["Pa", "hPa"] | None = None,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> Iterator[pa.Table]:
    """Streams `relative_humidity` of a reader: one table per group of fields (level, time, step, member), as soon
    as its last field arrives, released after. The arguments are those of `relative_humidity`."""
    plan = _rh_plan(
        temperature,
        dewpoint,
        specific_humidity,
        pressure,
        phase,
        temperature_units,
        pressure_units,
    )
    yield from _stream(
        reader,
        plan,
        "relative_humidity_fields",
        max_workers,
        with_locations,
        names,
        longitudes,
    )


# ---------------------------------------------------------------------------------------------------------------------
# Dewpoint


def dewpoint(
    source: Any,
    temperature: str = "2t",
    relative_humidity: str = "2r",
    *,
    specific_humidity: str | None = None,
    pressure: str = "level",
    phase: Phase = "water",
    temperature_units: Literal["K", "degC"] | None = None,
    pressure_units: Literal["Pa", "hPa"] | None = None,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> pa.Table:
    """
    The dewpoint in K from the temperature and the relative humidity, or from the specific humidity and the pressure
    (the temperature is then not needed).

    Parameters
    ----------
    source : reader or pyarrow.Table
        As for `relative_humidity`.
    temperature, relative_humidity : str, default "2t" and "2r"
        The variables of the temperature and the relative humidity (%), e.g. ``"t"`` and ``"r"`` on pressure levels.
    specific_humidity : str, optional
        The variable of the specific humidity (kg kg**-1) instead: the dewpoint is that of its vapour pressure.
    pressure : str, default "level"
        As for `relative_humidity`.
    phase : "water", "ice" or "mixed", default "water"
        What the relative humidity is relative to: ECMWF and NCEP pressure level ``r`` are of the mixed phase,
        so pass ``"mixed"`` for them. Not used with ``specific_humidity``.
    temperature_units, pressure_units, max_workers, with_locations, names, longitudes
        As for `relative_humidity`.

    Returns
    -------
    pyarrow.Table
        The columns of ``to_table`` other than ``message_id``, ``shortName``, ``parameterId`` and the value (those of
        the temperature field, or of the specific humidity), then ``dewpoint`` (float64, K, over water), null where
        an input is null or NaN or the humidity is not positive.

    Raises
    ------
    ValueError
        As for `relative_humidity`.
    """
    plan = _dewpoint_plan(
        temperature,
        relative_humidity,
        specific_humidity,
        pressure,
        phase,
        temperature_units,
        pressure_units,
    )
    kwargs = dict(
        temperature=temperature, relative_humidity=relative_humidity, specific_humidity=specific_humidity,
        pressure=pressure, phase=phase, temperature_units=temperature_units, pressure_units=pressure_units,
        max_workers=max_workers, with_locations=with_locations, names=names, longitudes=longitudes,
    )  # fmt: skip
    return _run(source, plan, "dewpoint", kwargs, dewpoint_fields)


def dewpoint_fields(
    reader: Any,
    temperature: str = "2t",
    relative_humidity: str = "2r",
    *,
    specific_humidity: str | None = None,
    pressure: str = "level",
    phase: Phase = "water",
    temperature_units: Literal["K", "degC"] | None = None,
    pressure_units: Literal["Pa", "hPa"] | None = None,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> Iterator[pa.Table]:
    """Streams `dewpoint` of a reader: one table per group of fields (level, time, step, member), as soon as its
    last field arrives, released after. The arguments are those of `dewpoint`."""
    plan = _dewpoint_plan(
        temperature,
        relative_humidity,
        specific_humidity,
        pressure,
        phase,
        temperature_units,
        pressure_units,
    )
    yield from _stream(
        reader, plan, "dewpoint_fields", max_workers, with_locations, names, longitudes
    )
