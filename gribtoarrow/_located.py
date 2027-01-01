"""The assembly of location and shape results, shared by every `FieldReader` (GRIB, Zarr, and any later format).

Holds what does not depend on where the values come from: the validated options of ``with_locations``, the
`Located` cache entry (the locations inside one grid), the column layout of the results of
``get_data_with_locations`` / ``get_data_in_shapes`` (and of their empty results), the choice among candidate points
(``nearest="valid"``, ``neighbours``, ``interpolate``) and the ``local_time`` columns. A format supplies only its
own hook: ``gather(indexes) -> values`` (the values at flat grid positions) and the identifying head values.

This module is the shared base of the readers: it must not import ``_reader`` or ``_zarr``.
"""

from __future__ import annotations

import functools
from collections.abc import Callable
from typing import Any, NamedTuple

import pyarrow as pa
import pyarrow.compute as pc

from . import _coords, _zarr_locations
from . import timezones as _timezones

#: nearest="valid" looks at most this far (km) when no ``max_distance`` is given (polarsgeotools' default)
DEFAULT_VALID_DISTANCE_KM = 75.0

ZONE_COLUMNS = ("timezone", "local_datetime")

#: The columns of a location result after ``datetime`` (``rank`` follows them with several neighbours, not
#: interpolated): the types of the nearest point tables of the core and of `_zarr_locations`
LOCATION_TAIL: dict[str, pa.DataType] = {
    "distance": pa.float64(),
    "nearestlatitude": pa.float64(),
    "nearestlongitude": pa.float64(),
    "value": pa.float64(),
}
RANK_TYPE = pa.int32()
#: The columns of a shape result after ``datetime``
SHAPE_TAIL: dict[str, pa.DataType] = {"latitude": pa.float64(), "longitude": pa.float64(), "value": pa.float64()}
#: The type of the ``fraction`` column of ``with_shapes(cells="fraction")``
FRACTION_TYPE = pa.float32()

def _combine(values: pa.Array | pa.ChunkedArray) -> pa.Array:
    return values.combine_chunks() if isinstance(values, pa.ChunkedArray) else values


#: The values of the head columns: parameterId, modelNo, forecast_date, datetime
Head = tuple[Any, Any, Any, Any]


#: Arrays of up to this many rows are kept for the next message, which mostly has the same step, level, name and time: they
#: take longer to fill than to look up, and their many short calls make threads wait for each other (a cache of at most
#: 64 arrays of 8 byte values is 32 MB)
_SHARED_ROWS = 2**16


def _filled(value: Any, data_type: pa.DataType, n: int) -> pa.Array:
    return pa.repeat(pa.scalar(value, data_type), n)


# (typed: True, 1 and 1.0 are equal keys)
_shared = functools.lru_cache(maxsize=64, typed=True)(_filled)


def repeat(value: Any, data_type: pa.DataType, n: int) -> pa.Array:
    """``value`` in ``n`` rows. The array may be shared with other tables (Arrow arrays are immutable)."""
    if n > _SHARED_ROWS or isinstance(value, float):  # (0.0 and -0.0 are equal keys too)
        return _filled(value, data_type, n)
    return _shared(value, data_type, n)


def repeat_string(value: str, n: int) -> pa.Array:
    # dictionary encoded: a constant string column costs 1 byte per row instead of 4 + len(value)
    return pa.DictionaryArray.from_arrays(repeat(0, pa.int8(), n), pa.array([value], pa.string()), safe=False)


class LocationOptions(NamedTuple):
    """The validated options of ``with_locations`` other than the locations themselves."""

    valid: bool  # nearest="valid"
    max_distance: float | None  # km; None: no limit
    neighbours: int
    idw: bool  # interpolate="idw"
    bilinear: bool = False  # interpolate="bilinear" (neighbours is 4, the corners of the cell)

    @property
    def is_default(self) -> bool:
        """The nearest grid point of each location, exactly as without options."""
        return not self.valid and self.max_distance is None and self.neighbours == 1 and not self.interpolated

    @property
    def interpolated(self) -> bool:
        """One weighted mean per location."""
        return self.idw or self.bilinear

    @property
    def rank(self) -> bool:
        """The output has a ``rank`` column (several neighbours per location, not interpolated)."""
        return self.neighbours > 1 and not self.interpolated


def location_options(nearest: str, max_distance: float | None, neighbours: int, interpolate: str | None) -> LocationOptions:
    if nearest not in ("cell", "valid"):
        raise ValueError(f"nearest must be 'cell' or 'valid', got {nearest!r}")
    if interpolate not in (None, "idw", "bilinear"):
        raise ValueError(f"interpolate must be None, 'idw' or 'bilinear', got {interpolate!r}")
    if isinstance(neighbours, bool) or not isinstance(neighbours, int) or neighbours < 1:
        raise ValueError(f"neighbours must be a positive integer, got {neighbours!r}")
    if interpolate == "bilinear":
        if neighbours not in (1, 4):
            raise ValueError(
                f"interpolate='bilinear' uses the 4 corners of the grid cell: leave out neighbours (got {neighbours!r})"
            )
        if max_distance is not None:
            raise ValueError("interpolate='bilinear' uses the corners of the grid cell: max_distance does not apply")
        return LocationOptions(nearest == "valid", None, 4, False, True)
    if interpolate is not None and neighbours < 2:
        raise ValueError("interpolate='idw' needs neighbours >= 2")
    if max_distance is not None:
        if isinstance(max_distance, bool) or not isinstance(max_distance, (int, float)) or not max_distance > 0:
            raise ValueError(f"max_distance must be a positive number of km, got {max_distance!r}")
        max_distance = float(max_distance)
    if nearest == "valid" and max_distance is None:
        max_distance = DEFAULT_VALID_DISTANCE_KM
    return LocationOptions(nearest == "valid", max_distance, neighbours, interpolate == "idw")


class Located:
    """The locations inside one grid: their nearest grid points and the pass through columns of those locations."""

    def __init__(
        self,
        hits: _zarr_locations.Hits,
        passthrough: pa.Table,
        candidates: _zarr_locations.Candidates | None = None,
        fraction: pa.Array | None = None,
    ) -> None:
        self.hits = hits
        self.passthrough = passthrough
        #: shapes only: the float32 fraction of each cell inside its shape (``cells="fraction"``)
        self.fraction = fraction
        #: the candidate grid points of the locations, for the options other than the default
        self.candidates = candidates

    @property
    def fetch_index(self) -> pa.Array:
        """The grid points whose values are needed (the items of the partial read planner): the nearest points of
        the locations, or all their candidates."""
        return self.hits.index if self.candidates is None else self.candidates.index


def located_columns(
    passthrough: pa.Table,
    n: int,
    head: Head,
    tail: list[tuple[str, Any]],
) -> pa.Table:
    """The pass through columns, parameterId, modelNo, forecast_date, datetime (``head``: their values, repeated
    ``n`` times), then `tail`: the columns of `get_data_with_locations` and `get_data_in_shapes` of every format, and
    of their empty results."""
    parameter_id, model_number, forecast_date, valid = head
    timestamp = pa.timestamp("us")
    names = list(passthrough.column_names)
    columns: list[Any] = list(passthrough.columns)
    for name, column in (
        ("parameterId", repeat(parameter_id, pa.int32(), n)),
        ("modelNo", repeat(model_number, pa.uint8(), n)),
        ("forecast_date", repeat(forecast_date, timestamp, n)),
        ("datetime", repeat(valid, timestamp, n)),
        *tail,
    ):
        names.append(name)
        columns.append(column)
    return pa.Table.from_arrays(
        [c if isinstance(c, pa.ChunkedArray) else pa.chunked_array([c], type=c.type) for c in columns],
        names=names,
    )


#: A function from the grid positions of the rows of a result (int64, null where a row has no point) to extra columns
#: (a `TableReader`'s ``keep=``), which `data_with_locations` / `data_in_shapes` append after the value (and rank)
Carry = Callable[[pa.Array], pa.Table]


def _carried(table: pa.Table, carry: Carry | None, index: pa.Array) -> pa.Table:
    if carry is None:
        return table
    extra = carry(index)
    for name in extra.column_names:
        if name in table.column_names:
            raise ValueError(f"keep= column {name!r} is already a column of the result: rename it in the source table")
        table = table.append_column(name, extra.column(name))
    return table


def _with_value(tail: list[tuple[str, Any]], values: Any) -> list[tuple[str, Any]]:
    """``tail`` plus the ``value`` column, unless the field has no values (a table without a value column)."""
    return tail if values is None else [*tail, ("value", values)]


def data_with_locations(
    located: Located,
    gather: Callable[[pa.Array], Any],
    head: Head,
    options: LocationOptions,
    carry: Carry | None = None,
) -> pa.Table:
    """`get_data_with_locations` of a field (legacy names, without ``local_time``), the values of which ``gather``
    reads at flat grid positions (None: the field has no values, the result has no ``value`` column)."""
    if located.candidates is not None:
        return with_candidates(located, gather, head, options, carry)
    n = len(located.hits.rows)
    values = gather(located.hits.index)
    table = located_columns(
        located.passthrough,
        n,
        head,
        _with_value(
            [
                ("distance", located.hits.distance),
                ("nearestlatitude", located.hits.nearest_latitude),
                ("nearestlongitude", located.hits.nearest_longitude),
            ],
            values,
        ),
    )
    return _carried(table, carry, located.hits.index)


def data_in_shapes(
    located: Located, gather: Callable[[pa.Array], Any], head: Head, carry: Carry | None = None
) -> pa.Table:
    """`get_data_in_shapes` of a field (legacy names)."""
    values = gather(located.hits.index)
    table = located_columns(
        located.passthrough,
        len(located.hits.rows),
        head,
        _with_value(
            [("latitude", located.hits.nearest_latitude), ("longitude", located.hits.nearest_longitude)], values
        ),
    )
    return _carried(table, carry, located.hits.index)


def with_candidates(
    located: Located,
    gather: Callable[[pa.Array], Any],
    head: Head,
    options: LocationOptions,
    carry: Carry | None = None,
) -> pa.Table:
    """`get_data_with_locations` for the options other than the default: the candidates' values are read (only
    their blocks), then each location chooses among them (``nearest="valid"``, ``neighbours``, ``interpolate``)."""
    candidates = located.candidates
    assert candidates is not None
    values = gather(candidates.index)
    locations = len(located.hits.rows)
    chosen = _zarr_locations.select(
        candidates,
        pa.repeat(pa.scalar(0.0, pa.float64()), len(candidates.index)) if values is None else values,
        locations,
        options.neighbours,
        options.valid,
        options.idw,
        options.bilinear,
    )
    passthrough = located.passthrough.take(chosen.column("row_index"))
    tail = [
        ("distance", chosen.column("distance")),
        ("nearestlatitude", chosen.column("nearestlatitude")),
        ("nearestlongitude", chosen.column("nearestlongitude")),
    ]
    tail = _with_value(tail, None if values is None else chosen.column("value"))
    if "rank" in chosen.column_names:
        tail.append(("rank", chosen.column("rank")))
    table = located_columns(passthrough, chosen.num_rows, head, tail)
    if carry is None:
        return table
    again = _zarr_locations.select(
        candidates, _positions(candidates, values, options), locations, options.neighbours, options.valid, False
    )
    # the same rows in the same order: the value of this run is the position of the candidate each row chose
    index = pc.take(candidates.index, again.column("value").cast(pa.int64()))
    return _carried(table, carry, index)


def _positions(candidates: _zarr_locations.Candidates, values: Any, options: LocationOptions) -> pa.Array:
    """The position of every candidate as its value, missing where its real value is (only ``nearest="valid"`` skips
    missing values, so only then does the choice depend on them): `select` on these gives the candidate each row chose."""
    n = len(candidates.index)
    positions = pa.array([], pa.float64())
    if n:
        ones = pa.repeat(pa.scalar(1.0, pa.float64()), n)
        positions = pc.call_function("subtract", [pc.call_function("cumulative_sum", [ones]), 1.0])
    if options.valid and values is not None:
        floats = values.cast(pa.float64())
        not_nan = pc.call_function("invert", [pc.call_function("is_nan", [floats])])
        present = pc.call_function("and_kleene", [pc.call_function("is_valid", [floats]), not_nan])
        positions = pc.call_function("if_else", [present, positions, pa.scalar(None, pa.float64())])
    return positions


def location_zones(table: pa.Table) -> tuple[pa.Array, pa.Array]:
    """The timezone of each location, looked up once (raises ImportError without tzfpy), keyed by surrogate_key."""
    for name in ZONE_COLUMNS:
        if name in table.column_names:
            raise ValueError(f"local_time=True adds the column {name!r}, but the locations already have one")
    keys = table.column("surrogate_key").combine_chunks()
    if len(keys.unique()) != len(keys):
        raise ValueError("local_time=True needs a unique surrogate_key for every location")
    lat, lon = _coords.normalise_lonlat(table.column("lat"), table.column("lon"), invalid_lat="null")
    zones = _timezones.lookup(_combine(lat), _combine(lon))
    return keys, zones


def with_local_time(table: pa.Table, zones: tuple[pa.Array, pa.Array] | None) -> pa.Table:
    """Appends ``timezone`` and ``local_datetime`` to a location result (no-op unless ``zones`` is given).

    Each row maps to its location by ``surrogate_key``, so rows of one location (neighbours, interpolation,
    null rows) all get that location's zone."""
    if zones is None:
        return table
    keys, names = zones
    position = pc.call_function(
        "index_in", [table.column("surrogate_key").combine_chunks()], options=pc.SetLookupOptions(keys)
    )
    timezone = pc.take(names, position)
    local = _timezones.to_local(table.column("datetime").combine_chunks(), timezone)
    return table.append_column("timezone", timezone).append_column("local_datetime", local)
