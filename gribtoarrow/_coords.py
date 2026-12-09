"""Normalisation of latitude / longitude values (`normalise_lonlat`), the one rule used wherever coordinates come in.

Implemented with ``pyarrow.compute`` only (no numpy).

The rules:

* Longitude wraps into a half-open range, ``"-180..180"`` = [-180, 180) (the default, as GeoArrow / CRS84 use) or
  ``"0..360"`` = [0, 360) (as many GRIB grids). The upper bound belongs to the next turn, so a point exactly on the
  antimeridian is ``-180`` in the default range (180 -> -180) and 360 -> 0 in ``"0..360"``. Values already inside the
  range are returned bit for bit unchanged.
* Latitude outside [-90, 90] follows ``invalid_lat``: ``"raise"`` (default), ``"clamp"`` or ``"null"``.
* Null stays null and NaN stays NaN, for both. NaN never counts as out of range. An infinite longitude has no
  position on the circle and becomes NaN.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any, Literal, cast, get_args

import pyarrow as pa
import pyarrow.compute as _pc

pc: Any = _pc  # the functions of pyarrow.compute are generated at import time, invisible to type checkers

__all__ = ["InvalidLat", "InvalidLocationLat", "LonRange", "normalise_lonlat"]

LonRange = Literal["-180..180", "0..360"]
InvalidLat = Literal["raise", "clamp", "null"]
#: what `with_locations` does with a location whose latitude is outside [-90, 90]
InvalidLocationLat = Literal["drop", "raise", "clamp"]
_LOCATION_POLICIES: dict[str, InvalidLat] = {"drop": "null", "raise": "raise", "clamp": "clamp"}
_LOWER_BOUND: dict[str, float] = {"-180..180": -180.0, "0..360": 0.0}  # the width of both is 360
_POLICIES: tuple[str, ...] = get_args(InvalidLat)


def _to_float64(values: Any, name: str) -> Any:
    """``values`` (Arrow array, chunked array or any sequence) as float64; strings are parsed."""
    if isinstance(values, (pa.Array, pa.ChunkedArray)):
        array = values
    elif isinstance(values, (str, bytes)) or not isinstance(values, Iterable):
        raise TypeError(f"{name} must be an array or a sequence of numbers, not {type(values).__name__}")
    else:
        try:
            array = pa.array(values)
        except (pa.ArrowException, TypeError) as e:
            raise ValueError(f"{name}: cannot read the values as numbers ({e})") from None
    if pa.types.is_dictionary(array.type):
        array = array.cast(array.type.value_type)
    kind = array.type
    if not (
        pa.types.is_null(kind)
        or pa.types.is_integer(kind)
        or pa.types.is_floating(kind)
        or pa.types.is_decimal(kind)
        or pa.types.is_string(kind)
        or pa.types.is_large_string(kind)
    ):
        raise TypeError(f"{name} must hold numbers or numeric strings, not {kind}")
    if kind == pa.float64():
        return array
    try:
        return array.cast(pa.float64())
    except pa.ArrowInvalid as e:
        raise ValueError(f"{name} holds a value which is not a number: {e}") from None


def _wrap(lon: Any, low: float) -> Any:
    """Longitudes in [low, low + 360). Values inside the range are untouched; the upper bound falls to ``low``."""
    high = low + 360.0
    turns = pc.floor(pc.divide(pc.subtract(lon, low), 360.0))
    wrapped = pc.subtract(lon, pc.multiply(turns, 360.0))
    # a tiny value below ``low`` rounds to ``high`` when a turn is added: that is the same point as ``low``
    wrapped = pc.if_else(pc.greater_equal(wrapped, high), low, wrapped)
    inside = pc.fill_null(pc.and_(pc.greater_equal(lon, low), pc.less(lon, high)), False)
    wrapped = pc.if_else(inside, lon, wrapped)
    # +-inf has no position on the circle
    return pc.if_else(pc.fill_null(pc.is_inf(lon), False), float("nan"), wrapped)


def _check_latitude(lat: Any, policy: str, name: str) -> Any:
    bad = pc.fill_null(pc.or_(pc.greater(lat, 90.0), pc.less(lat, -90.0)), False)  # NaN compares False
    count = pc.sum(pc.cast(bad, pa.int64())).as_py() or 0
    if not count:
        return lat
    if policy == "raise":
        found = pc.filter(lat, bad)
        first = (found if isinstance(found, pa.Array) else found.combine_chunks())[0].as_py()
        raise ValueError(
            f"{name} has {count} value{'s' if count != 1 else ''} outside [-90, 90] (the first is {first!r}); "
            f"fix them, or pass invalid_lat='clamp' or 'null'"
        )
    if policy == "null":
        return pc.if_else(bad, pa.scalar(None, pa.float64()), lat)
    return pc.if_else(pc.greater(lat, 90.0), 90.0, pc.if_else(pc.less(lat, -90.0), -90.0, lat))


def location_policy(invalid_lat: object) -> InvalidLat:
    """The `normalise_lonlat` policy for ``invalid_lat`` of `with_locations` (``"drop"`` makes the latitude null, and a
    location with a null latitude finds no grid point)."""
    if invalid_lat not in _LOCATION_POLICIES:
        raise ValueError(f"invalid_lat must be 'drop', 'raise' or 'clamp', not {invalid_lat!r}")
    return _LOCATION_POLICIES[cast(str, invalid_lat)]


def normalise_lonlat(
    lat: Sequence[Any] | pa.Array | pa.ChunkedArray,
    lon: Sequence[Any] | pa.Array | pa.ChunkedArray,
    *,
    lon_range: LonRange = "-180..180",
    invalid_lat: InvalidLat = "raise",
    _names: tuple[str, str] = ("lat", "lon"),
) -> tuple[pa.Array | pa.ChunkedArray, pa.Array | pa.ChunkedArray]:
    """Latitudes and longitudes as float64 Arrow arrays, with the longitudes wrapped into one range.

    Parameters
    ----------
    lat, lon
        Arrow arrays or chunked arrays, or plain Python sequences, of the same length. Integers, float32 and numeric
        strings are converted to float64; a string which is not a number raises `ValueError`.
    lon_range
        ``"-180..180"`` (default, as GeoArrow / CRS84) wraps the longitudes into [-180, 180); ``"0..360"`` (as many
        GRIB grids) into [0, 360). Both ranges are half open: a point exactly on the antimeridian is **-180** in the
        default range (180 -> -180) and 360 becomes 0 in ``"0..360"``. A longitude already in the range is returned
        unchanged; -0.13 and 359.87 are the same point, written -0.13 in the default range and 359.87 (up to
        rounding) in ``"0..360"``.
    invalid_lat
        What to do with a latitude outside [-90, 90]: ``"raise"`` (default) raises `ValueError` giving the count and
        the first bad value; ``"clamp"`` moves it to +-90; ``"null"`` makes it null.

    Returns
    -------
    ``(lat, lon)``, float64 (chunked arrays if they came in as such). Null stays null and NaN stays NaN, in both,
    and NaN never counts as out of range. An infinite longitude becomes NaN.

    Example
    -------
    >>> lat, lon = normalise_lonlat([51.5, -33.9], [-0.13, 180.0])
    >>> lon.to_pylist()
    [-0.13, -180.0]
    """
    if lon_range not in _LOWER_BOUND:
        raise ValueError(f"lon_range must be '-180..180' or '0..360', not {lon_range!r}")
    if invalid_lat not in _POLICIES:
        raise ValueError(f"invalid_lat must be 'raise', 'clamp' or 'null', not {invalid_lat!r}")
    lat_name, lon_name = _names
    lats, lons = _to_float64(lat, lat_name), _to_float64(lon, lon_name)
    if len(lats) != len(lons):
        raise ValueError(f"{lat_name} and {lon_name} must have the same length, got {len(lats)} and {len(lons)}")
    return (
        cast("pa.Array | pa.ChunkedArray", _check_latitude(lats, invalid_lat, lat_name)),
        cast("pa.Array | pa.ChunkedArray", _wrap(lons, _LOWER_BOUND[lon_range])),
    )
