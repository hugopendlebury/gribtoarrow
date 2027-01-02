"""``with_locations(height=...)``: the 2 m temperature corrected for the height of a location above the model's ground.

The height of the model is read through the same selection of grid points (and weights) as the values, so that each row is
corrected with the height of the ground its value is for.
"""

from __future__ import annotations

import math
import os
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from . import _variables

#: °C per km: the mean of the atmosphere (ICAO)
LAPSE_RATE = 6.5
GRAVITY = 9.80665
COLUMNS = ("uncorrected_value", "height_difference")

#: what the height of the model may be called in a table
NAMES = ("orog", "z", "orography", "geopotential", "geopotential_at_surface")

_METRES = {"m", "gpm", "metre", "metres", "meter", "meters"}
_GEOPOTENTIAL = {"m**2 s**-2", "m2 s-2", "m^2 s^-2", "m**2/s**2", "m^2/s^2", "m2/s2"}
_DEGREES = {"k", "kelvin", "c", "°c", "degc", "deg_c", "celsius", "degree_celsius", "degrees_celsius"}
#: derivedForecast of GRIB2 which is a temperature (a mean, a minimum or a maximum), and not a spread
_TEMPERATURES_OF_ENSEMBLE = {0, 1, 6, 8, 9}
#: the same point, in degrees: GRIB1 keeps coordinates to 0.001
_SAME_POINT = 2e-3


def _call(name: str, *arguments: Any) -> Any:
    return pc.call_function(name, list(arguments))


def _index_in(values: Any, among: pa.Array) -> Any:
    return pc.call_function("index_in", [values], options=pc.SetLookupOptions(among))


def _key(field: Any, name: str) -> Any:
    get = getattr(field, "try_get_key", None)
    return None if get is None else get(name)


def is_corrected(field: Any) -> bool:
    """Whether the field is a 2 m temperature (and not, say, the spread of one in an ensemble)."""
    parameter = field._reader._parameter_of(field)[1]
    if parameter is None or parameter.canonical != "2m_temperature":
        return False
    derived = _key(field, "derivedForecast")
    if (isinstance(derived, int) and derived not in _TEMPERATURES_OF_ENSEMBLE) or _key(field, "dataType") == "es":
        return False
    units = field._reader._units_of(field)
    if units is not None and units.strip().lower() not in _DEGREES:
        raise ValueError(f"height= corrects temperatures in K or °C, but {field.variable} is in {units!r}")
    return True


def _is_model_height(field: Any) -> bool:
    parameter: _variables.Parameter | None = field._reader._parameter_of(field)[1]
    canonical = None if parameter is None else parameter.canonical
    if canonical == "orography" or field.variable in ("orog", "geopotential_at_surface"):
        return True
    if canonical in ("geopotential", "geopotential_height") or field.variable == "z":
        return field.level_type == "surface" or (field.level_type is None and field.level is None)
    return False


def _to_metres(field: Any) -> float:
    units = field._reader._units_of(field)
    if units is None:
        parameter = field._reader._parameter_of(field)[1]
        units = None if parameter is None else parameter.units
    text = "" if units is None else units.strip().lower()
    if text in _METRES:
        return 1.0
    if text in _GEOPOTENTIAL:
        return 1.0 / GRAVITY
    raise ValueError(f"model_height: {field.variable} is in {units!r}, not a height (m) or a geopotential (m**2 s**-2)")


@dataclass(frozen=True)
class _Ground:
    """The height of a model's ground at the rows of a location result."""

    grid_id: str
    size: Any  # the number of points of the grid, None if not known
    rows: pa.Array  # which location and neighbour: see `HeightCorrection._rows`
    height: pa.Array  # m
    latitude: pa.Array
    longitude: pa.Array


def _column(table: pa.Table, name: str) -> pa.Array:
    return table.column(name).combine_chunks()


class HeightCorrection:
    """The heights of the locations and of the model, and the rate. Immutable: readers and threads may share it."""

    def __init__(self, keys: pa.Array, station: pa.Array, neighbours: int, interpolated: bool, rate: float) -> None:
        self._keys = keys
        self._station = station
        self._neighbours = neighbours
        self._interpolated = interpolated
        self._rate = rate
        self._grounds: list[_Ground] = []

    def _rows(self, table: pa.Table) -> pa.Array:
        """A number for the location and the neighbour of each row."""
        row = _index_in(_column(table, "surrogate_key"), self._keys).cast(pa.int64())
        if "rank" not in table.column_names:
            return row
        return _call("add", _call("multiply", row, pa.scalar(self._neighbours + 1)), _column(table, "rank").cast(pa.int64()))

    def add_ground(self, field: Any, every: bool) -> None:
        """Reads the height of the model from ``field``. ``every=False``: only the first field of a grid."""
        grid_id = field.grid_id
        known = next((g for g in self._grounds if g.grid_id == grid_id), None)
        if known is not None and not every:
            return
        factor = _to_metres(field)
        table = field._data_with_locations()
        height = _call("multiply", _column(table, "value").cast(pa.float64()), pa.scalar(factor))
        if known is None:
            self._grounds.append(
                _Ground(
                    grid_id, _key(field, "numberOfDataPoints"), self._rows(table), height,
                    _column(table, "nearestlatitude"), _column(table, "nearestlongitude"),
                )
            )  # fmt: skip
            return
        differ = _call("max", _call("abs", _call("subtract", height, known.height))).as_py() if len(height) else None
        if differ is not None and differ > 1.0:
            raise ValueError(
                f"model_height has several heights for the same grid, up to {differ:.0f} m apart (of two models?): "
                "give a file with one of them"
            )

    @property
    def empty(self) -> bool:
        return not self._grounds

    def _height_at(self, field: Any, table: pa.Table) -> Any:
        """The height of the model at each row, None if there is none for the grid of the field."""
        rows = self._rows(table)
        grid_id = field.grid_id
        for ground in self._grounds:
            if ground.grid_id == grid_id:
                return _call("take", ground.height, _index_in(rows, ground.rows))
        # Files of one model may describe its grid in different ways (GRIB1, GRIB2, Zarr). The same grid points will do,
        # but for an interpolation the nearest one does not tell what the others are
        if self._interpolated:
            return None
        size = _key(field, "numberOfDataPoints")
        has_point = _column(table, "nearestlatitude").is_valid()
        for ground in self._grounds:
            if size is not None and ground.size is not None and size != ground.size:
                continue
            at = _index_in(rows, ground.rows)
            same = has_point
            for name, other, turn in (("latitude", ground.latitude, 0.0), ("longitude", ground.longitude, 360.0)):
                off = _call("abs", _call("subtract", _column(table, f"nearest{name}"), _call("take", other, at)))
                near = _call("less", off, pa.scalar(_SAME_POINT))
                if turn:
                    near = _call("or", near, _call("less", _call("abs", _call("subtract", off, pa.scalar(turn))), pa.scalar(_SAME_POINT)))
                same = _call("and", same, near.fill_null(False))
            if same.equals(has_point):
                return _call("take", ground.height, at)
        return None

    def apply(self, field: Any, table: pa.Table, scale: float = 1.0) -> pa.Table:
        """``table`` (the rows of ``field``) with the value corrected, and the columns `COLUMNS`. ``scale``: what one
        degree is after `with_conversions`."""
        if "value" not in table.column_names or not is_corrected(field):
            return self.without(table)
        value = _column(table, "value")
        model = self._height_at(field, table)
        if model is None:
            raise ValueError(
                f"model_height has no height for the grid of {field.variable}: it must be of the same model, at the same "
                "resolution"
            )
        station = _call("take", self._station, _index_in(_column(table, "surrogate_key"), self._keys))
        difference = _call("subtract", station, model)
        lacking = _call("sum", _call("and", value.is_valid(), difference.is_null())).as_py()
        if lacking:
            raise ValueError(f"model_height is missing (masked) at {lacking} row(s) where {field.variable} has a value")
        shift = _call("multiply", difference, pa.scalar(-self._rate / 1000.0 * scale))
        at = table.column_names.index("value")
        corrected = _call("add", value, shift)
        return self._append(table.set_column(at, "value", corrected), value, difference)

    def without(self, table: pa.Table) -> pa.Table:
        """The columns for rows which are not corrected: null."""
        nothing = pa.nulls(table.num_rows, pa.float64())
        return self._append(table, nothing, nothing)

    @staticmethod
    def _append(table: pa.Table, value: Any, difference: Any) -> pa.Table:
        return table.append_column(COLUMNS[0], value).append_column(COLUMNS[1], difference)


def check_arguments(height: Any, model_height: Any, lapse_rate: Any, valid: bool) -> None:
    if height is None:
        if model_height is not None or lapse_rate != LAPSE_RATE:
            raise ValueError("model_height and lapse_rate need height=, the column with the heights of the locations")
        return
    if not isinstance(height, str):
        raise TypeError(f"height must be the name of a column, got {height!r}")
    if isinstance(lapse_rate, bool) or not isinstance(lapse_rate, (int, float)) or not math.isfinite(lapse_rate):
        raise ValueError(f"lapse_rate must be a number of °C per km, got {lapse_rate!r}")
    if valid:
        raise ValueError("height= does not go with nearest='valid': the grid points could differ from those of the model height")


def prepare(table: pa.Table, height: str, options: Any, lapse_rate: float) -> HeightCorrection:
    """The correction for the locations ``table``, without the height of the model."""
    if height not in table.column_names:
        raise ValueError(
            f"height={height!r}: the locations have no such column. `gribtoarrow heights` or `add_heights` can add it"
        )
    for name in COLUMNS:
        if name in table.column_names:
            raise ValueError(f"height= adds the column {name!r}, but the locations already have one")
    try:
        station = _column(table, height).cast(pa.float64())
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError) as error:
        raise ValueError(f"height={height!r} does not hold numbers: {error}") from None
    for i, metres in enumerate(station.to_pylist()):
        if metres is None or not math.isfinite(metres):
            raise ValueError(f"height={height!r}: row {i + 1} of the locations has no height")
    keys = _column(table, "surrogate_key")
    if len(keys.unique()) != len(keys):
        raise ValueError("height= needs a unique surrogate_key for every location")
    return HeightCorrection(keys, station, options.neighbours, options.interpolated, float(lapse_rate))


def _index_row(row: dict[str, Any]) -> bool:
    """Whether a row of the index of a remote file (see `gribtoarrow.index`) is the height of the model."""
    return (row.get("variable") in ("HGT", "GP") and row.get("level") == "surface") or (
        row.get("param") in ("z", "orog") and row.get("levtype") == "sfc"
    )


def open_source(model_height: Any) -> Any:
    from ._open import open as open_any

    if isinstance(model_height, (str, os.PathLike)):
        text = os.fspath(model_height)
        if text.startswith(("http://", "https://", "gs://", "s3://")) and ".zarr" not in text:
            return open_any(text, where=_index_row)
        return open_any(model_height)
    if not hasattr(model_height, "_height_fields"):
        raise TypeError(f"model_height must be a path, a URL or a reader, got {type(model_height).__name__}")
    if model_height._locations is not None or model_height._shapes is not None:
        raise ValueError("model_height: this reader has locations or shapes of its own. Give a new one, or the path")
    return model_height


def read_grounds(correction: HeightCorrection, source: Any, predicates: Iterable[Any], explicit: bool) -> None:
    """Reads the heights of the model from ``source``, a reader with the same locations."""
    from ._reader import GribReader

    predicates = list(predicates)
    every = isinstance(source, GribReader)  # which may hold several models
    conversions, source._conversions = source._conversions, {}
    try:
        first, several = None, False
        for field in source._height_fields():
            if not all(predicate(field) for predicate in predicates):
                continue
            if _is_model_height(field):
                correction.add_ground(field, every)
            elif first is None:
                first = field
            else:
                several = True
        if correction.empty and explicit and first is not None and not several:
            correction.add_ground(first, every)  # the only field there is: whatever its name, its units must be right
    finally:
        source._conversions = conversions
    if correction.empty:
        raise ValueError(
            "model_height has no height of the model's ground (orog, or z at the surface)"
            if explicit
            else "this source has no height of the model's ground (orog, or z at the surface): give model_height=, a file "
            "of the same model which has it"
        )
