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

Wind chill and heat index
-------------------------
``wind_chill_temperature`` is the wind chill index of the JAG/TI group (Osczevski and Bluestein 2005, adopted by the NWS
and Environment Canada in 2001); ``heat_index_temperature`` is the NWS heat index (Rothfusz 1990, with the NWS
adjustments: https://www.wpc.ncep.noaa.gov/html/heatindex_equation.shtml). Both are temperatures ("feels like") in K.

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
    "heat_index",
    "heat_index_fields",
    "heat_index_temperature",
    "relative_humidity",
    "relative_humidity_fields",
    "relative_humidity_from_dewpoint",
    "saturation_vapour_pressure",
    "vapour_pressure_from_specific_humidity",
    "wind_chill",
    "wind_chill_fields",
    "wind_chill_temperature",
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
_ZERO_C = 273.15  # K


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


def _same_length(first: pa.Array, second: pa.Array, names: tuple[str, str]) -> None:
    if len(first) != len(second):
        raise ValueError(
            f"{names[0]} and {names[1]} have different lengths ({len(first)} and {len(second)})"
        )


def wind_chill_temperature(temperature: Any, wind_speed: Any) -> pa.Array:
    """
    The wind chill temperature in K of an air temperature in K and a wind speed in m s**-1 at 10 m: the JAG/TI index
    of the NWS and Environment Canada (2001), with ``T`` in degC and ``V`` in km h**-1::

        13.12 + 0.6215 T - 11.37 V**0.16 + 0.3965 T V**0.16

    It is defined only for ``T <= 10`` degC and ``V > 4.8`` km h**-1 (1.33 m s**-1): null elsewhere, and where an
    input is null or NaN.
    """
    t, v = _as_float_array(temperature), _as_float_array(wind_speed)
    _same_length(t, v, ("temperature", "wind_speed"))
    t = pc.subtract(_no_nan(t), _ZERO_C)
    v = pc.multiply(_no_nan(v), 3.6)
    domain = pc.and_(pc.less_equal(t, 10.0), pc.greater(v, 4.8))
    v16 = pc.power(pc.if_else(domain, v, 1.0), 0.16)
    index = pc.add(
        pc.subtract(pc.add(13.12, pc.multiply(t, 0.6215)), pc.multiply(v16, 11.37)),
        pc.multiply(pc.multiply(t, v16), 0.3965),
    )
    return _no_nan(pc.if_else(domain, pc.add(index, _ZERO_C), _NULL))


def heat_index_temperature(temperature: Any, relative_humidity: Any) -> pa.Array:
    """
    The heat index in K of an air temperature in K and a relative humidity in %: the NWS algorithm, in degF.

    The simple formula ``0.5 (T + 61 + 1.2 (T - 68) + 0.094 RH)`` is used where the mean of it and ``T`` is below
    80 degF. Otherwise it is the Rothfusz regression::

        -42.379 + 2.04901523 T + 10.14333127 RH - 0.22475541 T RH - 0.00683783 T**2 - 0.05481717 RH**2
        + 0.00122874 T**2 RH + 0.00085282 T RH**2 - 0.00000199 T**2 RH**2

    less ``(13 - RH) / 4 * sqrt((17 - |T - 95|) / 17)`` where ``RH < 13 %`` and ``80 <= T <= 112`` degF, plus
    ``(RH - 85) / 10 * (87 - T) / 5`` where ``RH > 85 %`` and ``80 <= T <= 87`` degF.

    Unlike the wind chill it is defined for every temperature (the simple formula is the NWS's below 80 degF, where
    it is close to the temperature), but it is meant for warm conditions: the regression is fitted for 80 degF
    (26.7 degC) and above, and for humidities from 0 to 100 %. Null where an input is null or NaN.
    """
    t, rh = _as_float_array(temperature), _as_float_array(relative_humidity)
    _same_length(t, rh, ("temperature", "relative_humidity"))
    f = pc.add(pc.multiply(pc.subtract(_no_nan(t), _ZERO_C), 1.8), 32.0)
    r = _no_nan(rh)
    simple = pc.multiply(
        pc.add(
            pc.add(pc.add(f, 61.0), pc.multiply(pc.subtract(f, 68.0), 1.2)),
            pc.multiply(r, 0.094),
        ),
        0.5,
    )
    f2, r2 = pc.multiply(f, f), pc.multiply(r, r)
    terms = [
        -42.379,
        pc.multiply(f, 2.04901523),
        pc.multiply(r, 10.14333127),
        pc.multiply(pc.multiply(f, r), -0.22475541),
        pc.multiply(f2, -0.00683783),
        pc.multiply(r2, -0.05481717),
        pc.multiply(pc.multiply(f2, r), 0.00122874),
        pc.multiply(pc.multiply(f, r2), 0.00085282),
        pc.multiply(pc.multiply(f2, r2), -0.00000199),
    ]
    regression = terms[0]
    for term in terms[1:]:
        regression = pc.add(regression, term)
    warm = pc.and_(pc.greater_equal(f, 80.0), pc.less_equal(f, 112.0))
    dry = pc.and_(pc.less(r, 13.0), warm)
    root = pc.sqrt(
        pc.max_element_wise(
            pc.divide(pc.subtract(17.0, pc.abs(pc.subtract(f, 95.0))), 17.0), 0.0
        )
    )
    low = pc.multiply(pc.divide(pc.subtract(13.0, r), 4.0), root)
    regression = pc.if_else(dry, pc.subtract(regression, low), regression)
    humid = pc.and_(
        pc.greater(r, 85.0), pc.and_(pc.greater_equal(f, 80.0), pc.less_equal(f, 87.0))
    )
    high = pc.multiply(
        pc.divide(pc.subtract(r, 85.0), 10.0), pc.divide(pc.subtract(87.0, f), 5.0)
    )
    regression = pc.if_else(humid, pc.add(regression, high), regression)
    hot = pc.greater_equal(pc.divide(pc.add(simple, f), 2.0), 80.0)
    result = pc.if_else(hot, regression, simple)
    return _no_nan(pc.add(pc.divide(pc.subtract(result, 32.0), 1.8), _ZERO_C))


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


def _wind_chill_plan(
    temperature: str,
    u: str,
    v: str,
    wind_speed: str | None,
    temperature_units: str | None,
) -> _Plan:
    _check_units(temperature_units, None)
    variables = {"temperature": temperature}
    if wind_speed is None:
        variables.update(u=u, v=v)
    else:
        variables["wind_speed"] = wind_speed

    def compute(parts: Parts) -> pa.Table:
        base, values = _join(parts, "temperature", False, levels=False)
        t = _kelvin(
            values["temperature"],
            temperature_units,
            parts["temperature"][1],
            temperature,
        )
        if wind_speed is None:
            speed = pc.sqrt(
                pc.add(
                    pc.multiply(values["u"], values["u"]),
                    pc.multiply(values["v"], values["v"]),
                )
            )
        else:
            speed = values["wind_speed"]
        return base.append_column("wind_chill", wind_chill_temperature(t, speed))

    # 2 m temperature goes with 10 m wind
    return _Plan(variables, False, compute)


def _heat_index_plan(
    temperature: str,
    relative_humidity: str,
    dewpoint: str | None,
    temperature_units: str | None,
) -> _Plan:
    _check_units(temperature_units, None)
    humidity = (
        {"dewpoint": dewpoint}
        if dewpoint is not None
        else {"relative_humidity": relative_humidity}
    )
    variables = {"temperature": temperature, **humidity}

    def compute(parts: Parts) -> pa.Table:
        base, values = _join(parts, "temperature", False, levels=True)
        t = _kelvin(
            values["temperature"],
            temperature_units,
            parts["temperature"][1],
            temperature,
        )
        if dewpoint is None:
            rh = values["relative_humidity"]
        else:
            td = _kelvin(
                values["dewpoint"], temperature_units, parts["dewpoint"][1], dewpoint
            )
            rh = relative_humidity_from_dewpoint(t, td)
        return base.append_column("heat_index", heat_index_temperature(t, rh))

    return _Plan(variables, True, compute)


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


# ---------------------------------------------------------------------------------------------------------------------
# Wind chill


def wind_chill(
    source: Any,
    temperature: str = "2t",
    u: str = "10u",
    v: str = "10v",
    *,
    wind_speed: str | None = None,
    temperature_units: Literal["K", "degC"] | None = None,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> pa.Table:
    """
    The wind chill temperature in K from the 2 m temperature and the 10 m wind (see `wind_chill_temperature` for the
    formula and its domain).

    Parameters
    ----------
    source : reader or pyarrow.Table
        As for `relative_humidity`.
    temperature, u, v : str, default "2t", "10u" and "10v"
        The variables of the temperature and of the wind components. The speed is ``sqrt(u**2 + v**2)``, so a grid
        relative wind needs no rotation. The fields are paired by time, step and member, not level (2 m and 10 m,
        or ``surface`` in some files).
    wind_speed : str, optional
        The variable of the wind speed (m s**-1), e.g. ``"10si"``, instead of ``u`` and ``v`` (not read then).
    temperature_units : "K" or "degC", optional
        Of the temperature field. By default those of a reader's field; a table has no units: K.
    max_workers, with_locations, names, longitudes
        As for `wind`.

    Returns
    -------
    pyarrow.Table
        The columns of ``to_table`` other than ``message_id``, ``shortName``, ``parameterId`` and the value (those of
        the temperature field), then ``wind_chill`` (float64, K), null where the temperature is above 10 degC, the
        wind is 4.8 km h**-1 or less, or an input is null or NaN.

    Raises
    ------
    ValueError
        As for `relative_humidity`.
    """
    plan = _wind_chill_plan(temperature, u, v, wind_speed, temperature_units)
    kwargs = dict(
        temperature=temperature, u=u, v=v, wind_speed=wind_speed, temperature_units=temperature_units,
        max_workers=max_workers, with_locations=with_locations, names=names, longitudes=longitudes,
    )  # fmt: skip
    return _run(source, plan, "wind_chill", kwargs, wind_chill_fields)


def wind_chill_fields(
    reader: Any,
    temperature: str = "2t",
    u: str = "10u",
    v: str = "10v",
    *,
    wind_speed: str | None = None,
    temperature_units: Literal["K", "degC"] | None = None,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> Iterator[pa.Table]:
    """Streams `wind_chill` of a reader: one table per group of fields (time, step, member), as soon as its last
    field arrives, released after. The arguments are those of `wind_chill`."""
    plan = _wind_chill_plan(temperature, u, v, wind_speed, temperature_units)
    yield from _stream(
        reader,
        plan,
        "wind_chill_fields",
        max_workers,
        with_locations,
        names,
        longitudes,
    )


# ---------------------------------------------------------------------------------------------------------------------
# Heat index


def heat_index(
    source: Any,
    temperature: str = "2t",
    relative_humidity: str = "2r",
    *,
    dewpoint: str | None = None,
    temperature_units: Literal["K", "degC"] | None = None,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> pa.Table:
    """
    The heat index in K from the temperature and the relative humidity, or the dewpoint (see `heat_index_temperature`
    for the formula: it is meant for warm conditions).

    Parameters
    ----------
    source : reader or pyarrow.Table
        As for `relative_humidity`.
    temperature, relative_humidity : str, default "2t" and "2r"
        The variables of the temperature and the relative humidity (%), paired by level, time, step and member.
    dewpoint : str, optional
        The variable of the dewpoint, e.g. ``"2d"``, instead of the relative humidity (not read then): the relative
        humidity is that over water (`relative_humidity_from_dewpoint`).
    temperature_units : "K" or "degC", optional
        Of the temperature and dewpoint fields. By default those of a reader's fields; a table has no units: K.
    max_workers, with_locations, names, longitudes
        As for `wind`.

    Returns
    -------
    pyarrow.Table
        The columns of ``to_table`` other than ``message_id``, ``shortName``, ``parameterId`` and the value (those of
        the temperature field), then ``heat_index`` (float64, K), null where an input is null or NaN.

    Raises
    ------
    ValueError
        As for `relative_humidity`.
    """
    plan = _heat_index_plan(temperature, relative_humidity, dewpoint, temperature_units)
    kwargs = dict(
        temperature=temperature, relative_humidity=relative_humidity, dewpoint=dewpoint,
        temperature_units=temperature_units, max_workers=max_workers, with_locations=with_locations,
        names=names, longitudes=longitudes,
    )  # fmt: skip
    return _run(source, plan, "heat_index", kwargs, heat_index_fields)


def heat_index_fields(
    reader: Any,
    temperature: str = "2t",
    relative_humidity: str = "2r",
    *,
    dewpoint: str | None = None,
    temperature_units: Literal["K", "degC"] | None = None,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> Iterator[pa.Table]:
    """Streams `heat_index` of a reader: one table per group of fields (level, time, step, member), as soon as its
    last field arrives, released after. The arguments are those of `heat_index`."""
    plan = _heat_index_plan(temperature, relative_humidity, dewpoint, temperature_units)
    yield from _stream(
        reader,
        plan,
        "heat_index_fields",
        max_workers,
        with_locations,
        names,
        longitudes,
    )
