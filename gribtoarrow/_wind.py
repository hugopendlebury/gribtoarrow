"""Wind speed and direction from the u / v components of the wind.

Wind is stored as two fields: the eastward component u and the northward component v (``10u`` / ``10v``,
``u`` / ``v``, ``UGRD`` / ``VGRD``, Zarr ``10m_u_component_of_wind`` / ``10m_v_component_of_wind``).
`wind` pairs them (same grid point, level, time and ensemble member) and returns the speed and the direction.

Conventions
-----------
``wind_speed``
    ``hypot(u, v)``, in the unit of the components.
``wind_direction``
    The meteorological direction: where the wind comes FROM, in degrees clockwise from north, in [0, 360).
    ``(270 - degrees(atan2(v, u))) mod 360``, i.e. a wind blowing towards the south (u = 0, v < 0) comes from
    the north (0), a westerly wind (u > 0, v = 0) is 270. A calm wind (u = v = 0) has no direction: it is
    reported as 0.

Grid-relative winds
-------------------
GRIB flags winds of projected grids (Lambert, polar stereographic, rotated lat/lon) which follow the grid axes
instead of east / north with ``uvRelativeToGrid=1`` (HRRR is one). `wind` and `wind_fields` rotate them to
earth-relative before computing the speed and direction (and before ``keep_components`` appends u and v), so the
columns they return are always eastward / northward. `rotate_wind` does the same for arrays you hold yourself.

The rotation angle ``a`` is the angle, clockwise from true north, of the grid's +y axis at the point::

    u_e =  u_g * cos(a) + v_g * sin(a)
    v_e = -u_g * sin(a) + v_g * cos(a)

Lambert conformal: ``a = n * (lon - LoV)``; polar stereographic: ``a = +/-(lon - orientation)`` (minus when the
south pole is on the projection plane); rotated lat/lon: the bearing of the rotated pole at the point. Mercator
and the regular / reduced lat/lon and Gaussian grids are already east / north. Any other grid flagged
grid-relative raises ``ValueError``.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from typing import Any

import pyarrow as pa
import pyarrow.compute as _pc

from . import _longitudes, _names, _variables

#: pyarrow.compute functions are generated at import time, which the type checkers can not see
pc: Any = _pc

__all__ = ["rotate_wind", "wind", "wind_fields", "wind_from_components"]

#: grids whose axes are east / north, so that u / v are earth-relative whatever ``uvRelativeToGrid`` says
_EARTH_RELATIVE_GRIDS = frozenset(
    {"regular_ll", "regular_gg", "reduced_ll", "reduced_gg"}
)
#: columns which identify the field a row comes from; the rows of a field are contiguous (`message_id`)
_KEY_COLUMNS = ("step", "level", "typeOfLevel", "datetime", "member")
#: columns which differ between the u and the v field of a pair (the rest must be identical)
_PAIR_COLUMNS = ("message_id", "shortName", "parameterId")
_VALUE_COLUMNS = _names.VALUE_COLUMNS
#: (latitude, longitude) columns of a per-field table, by preference: the point the value belongs to
_LAT_LON_COLUMNS = (
    ("nearestlatitude", "nearestlongitude"),
    ("Latitudes", "Longitudes"),
    ("latitude", "longitude"),
)


def wind_from_components(u: Any, v: Any) -> tuple[pa.Array, pa.Array]:
    """
    Wind speed and meteorological direction from the components.

    Parameters
    ----------
    u, v
        The eastward and northward components (pyarrow arrays / chunked arrays, numpy arrays or lists).

    Returns
    -------
    (pyarrow.Array, pyarrow.Array)
        ``hypot(u, v)`` and the direction the wind comes from, degrees clockwise from north in [0, 360)
        (``(270 - degrees(atan2(v, u))) mod 360``). A calm wind (u = v = 0) has direction 0. A null (or NaN)
        component gives a null (NaN) speed and direction.
    """
    ua, va = _as_float_array(u), _as_float_array(v)
    if len(ua) != len(va):
        raise ValueError(f"u and v have different lengths ({len(ua)} and {len(va)})")
    speed = pc.sqrt(pc.add(pc.multiply(ua, ua), pc.multiply(va, va)))
    degrees = pc.multiply(pc.atan2(pc.negate(ua), pc.negate(va)), 180.0 / math.pi)
    direction = pc.subtract(
        degrees, pc.multiply(pc.floor(pc.divide(degrees, 360.0)), 360.0)
    )
    # a tiny negative angle rounds up to 360; a calm wind (arctan2(-0, -0) is 180) has no direction: both give 0
    direction = pc.if_else(pc.greater_equal(direction, 360.0), 0.0, direction)
    direction = pc.if_else(pc.equal(speed, 0.0), 0.0, direction)
    direction = pc.add(direction, 0.0)  # -0.0 -> 0.0
    return speed, direction


def _as_float_array(values: Any) -> pa.Array:
    if isinstance(values, pa.ChunkedArray):
        values = values.combine_chunks()
    elif not isinstance(values, pa.Array):
        values = pa.array(values)
    return values.cast(pa.float64())


def wind(
    source: Any,
    u: str = "10u",
    v: str = "10v",
    *,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    keep_components: bool = False,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> pa.Table:
    """
    Pairs the u and v fields of the wind and returns their speed and direction.

    Parameters
    ----------
    source : reader or pyarrow.Table
        A `GribReader` / `ZarrReader` (the reader is not modified, so set ``where`` / ``with_locations`` /
        ``with_shapes`` on it beforehand; fields other than u and v are never decoded; see `wind_fields` to stream the pairs with bounded memory), or a long table as returned
        by ``to_table`` (whole fields, ``with_locations`` or ``with_shapes``) which holds the u and v fields. A
        table without a ``member`` column must not hold several ensemble members.
    u, v : str
        The variable (GRIB shortName, Zarr variable) of the eastward and northward component, e.g. ``"u"`` and
        ``"v"``, ``"UGRD"`` and ``"VGRD"``, ``"10m_u_component_of_wind"`` and ``"10m_v_component_of_wind"``.
    max_workers : int, optional
        Decoding threads of a reader, see ``map``.
    with_locations : bool, optional
        Of a reader: read the fields with locations / shapes (as ``to_table``). Defaults to True if the reader
        has locations or shapes set.
    keep_components : bool, default False
        Also return the components as columns ``u`` and ``v``.
    names : {"legacy", "v1"}, optional
        The names of the coordinate columns of the result of a reader, as in ``to_table`` (see
        `gribtoarrow.set_column_names`). A table source is not renamed: the result keeps the names of the table.
    longitudes : {"normalised", "file", "both"}, optional
        The longitude of the grid point of the result of a reader, as in ``to_table`` (see
        `gribtoarrow.set_longitudes`). A table source keeps its longitudes.

    Returns
    -------
    pyarrow.Table
        One row per grid point (or location / shape cell) of every (level, time, member) which has both
        components, in the order of the u fields. Columns: those of ``to_table`` other than ``message_id``,
        ``shortName``, ``parameterId`` and the value (so ``step``, ``level``, ``typeOfLevel``, ``datetime`` and
        the coordinates / location columns), a ``member`` column (the ensemble member, null if none), then
        ``wind_speed`` and ``wind_direction`` (float64, see `wind_from_components`: direction the wind comes
        from, clockwise from north in [0, 360), calm is 0), and ``u`` / ``v`` with ``keep_components`` (the kept
        components are earth-relative: eastward / northward, rotated if the grid is Lambert, polar stereographic or
        rotated lat/lon). A null component gives null speed and direction.

    Raises
    ------
    ValueError
        If u or v is absent, a u field has no v field of the same level / time / member (or the reverse), two
        fields have the same level / time / member (an ensemble table without ``member``), the two fields are not
        on the same points, a field is grid-relative on a projection which is not supported (see `rotate_wind`),
        a GRIB key needed for the rotation is missing, or only one of u and v is grid-relative.

    Notes
    -----
    Grid-relative winds (``uvRelativeToGrid=1``) are rotated to east / north at each point from the projection keys
    of the message. A location uses the angle of its nearest grid point; ``interpolate="idw"`` values are rotated
    after the interpolation with the angle of the nearest point (the error is about 0.02 degrees per 3 km cell,
    negligible). A table source and Zarr fields carry no projection keys and are not rotated: rotate them with
    `rotate_wind`.

    Fields are paired by their identity (``step``, ``level``, ``typeOfLevel``, ``datetime``, ``member``), and then
    row by row, after checking that all the other columns (coordinates, location / shape ids) agree.
    With a reader the fields are paired as they arrive (`wind_fields`): the memory held while pairing is the
    unmatched fields (about one if u and v are adjacent in the file, all the u fields if they all precede the v
    fields), plus the result, which is whole: use `wind_fields` and write each table out for large files.
    """
    if u == v:
        raise ValueError("u and v must be different variables")
    if isinstance(source, pa.Table):
        return _wind_table(source, u, v, keep_components)
    if not (hasattr(source, "map") and hasattr(source, "_field_table")):
        raise TypeError(
            f"wind() takes a reader or a pyarrow.Table, not {type(source).__name__}"
        )
    tables = list(
        wind_fields(
            source,
            u,
            v,
            max_workers=max_workers,
            with_locations=with_locations,
            keep_components=keep_components,
            names=names,
            longitudes=longitudes,
        )
    )
    if not tables:
        raise ValueError(f"no {u!r} or {v!r} field found")
    return pa.concat_tables(tables)


def wind_fields(
    reader: Any,
    u: str = "10u",
    v: str = "10v",
    *,
    max_workers: int | None = None,
    with_locations: bool | None = None,
    keep_components: bool = False,
    names: _names.ColumnNames | None = None,
    longitudes: _longitudes.Longitudes | None = None,
) -> Iterator[pa.Table]:
    """
    Streams the wind of a reader: one table (the columns of `wind`) for each pair of u and v fields.

    The fields are decoded in parallel by ``reader.map(..., ordered=True)`` (fields other than u and v are skipped
    without decoding). A field waits in a buffer until its partner (same level, level type, time, step, member and
    grid) arrives, then the pair is combined, yielded and released. The memory is therefore bounded by the unmatched
    fields: about one when u and v are adjacent in the source (the usual GFS / ECMWF / MEPS order), up to every u
    field if all the u fields precede the v fields; ``map`` may also prefetch a few decoded fields. Use this
    with ``to_parquet`` / ``pyarrow.parquet.ParquetWriter`` to process files which do not fit in memory.
    The reader is not modified. The arguments are those of `wind`; ``names`` names the coordinate columns and ``longitudes`` sets their longitudes.

    Raises
    ------
    ValueError
        When the iteration reaches it: a grid-relative field, a component seen twice before its partner
        (ambiguous), the pair not on the same points, fields left without a partner at the end (listed), or no u
        and v field at all. Pairs yielded before the error stay valid.
    """
    if u == v:
        raise ValueError("u and v must be different variables")
    if not (hasattr(reader, "map") and hasattr(reader, "_field_table")):
        raise TypeError(f"wind_fields() takes a reader, not {type(reader).__name__}")
    use_locations = (
        reader._selects_points() if with_locations is None else with_locations
    )
    naming = _names.resolve(names, reader)
    lons = _longitudes.resolve(longitudes, reader)

    def read(field: Any) -> tuple[Any, str, pa.Table, _Rotation | None] | None:
        if field.variable not in (u, v):
            return None
        rotation = _rotation(field)
        table = reader._field_table(field, use_locations)
        if "member" not in table.column_names:
            member = pa.array([field.member] * table.num_rows, pa.int64())
            position = (
                table.column_names.index("datetime") + 1
                if "datetime" in table.column_names
                else table.num_columns
            )
            table = table.add_column(position, "member", member)
        key = (
            field.level,
            field.level_type,
            field.valid_time,
            field.step,
            field.member,
            field.grid_id,
        )
        return key, "u" if field.variable == u else "v", table, rotation

    pending: dict[str, dict[Any, tuple[pa.Table, _Rotation | None]]] = {
        "u": {},
        "v": {},
    }
    angles_cache: dict[Any, tuple[pa.Array, pa.Array]] = {}
    labels = {"u": u, "v": v}
    matched = 0
    for item in reader.map(read, ordered=True, max_workers=max_workers):
        if item is None:
            continue
        key, label, table, rotation = item
        other = "v" if label == "u" else "u"
        if key in pending[label]:
            raise ValueError(
                f"several {labels[label]!r} fields have the same level, level type, time, step, member and grid "
                f"{key[:5]}: the pairing with {labels[other]!r} is ambiguous"
            )
        partner = pending[other].pop(key, None)
        if partner is None:
            pending[label][key] = (table, rotation)
            continue
        other_table, other_rotation = partner
        ut, vt = (table, other_table) if label == "u" else (other_table, table)
        u_rotation, v_rotation = (
            (rotation, other_rotation) if label == "u" else (other_rotation, rotation)
        )
        if u_rotation != v_rotation:
            raise ValueError(
                f"the {u!r} and {v!r} fields at {key[:5]} are not rotated alike: "
                f"u is {_describe(u_rotation)} but v is {_describe(v_rotation)}"
            )
        value_name = next(n for n in _VALUE_COLUMNS if n in ut.column_names)
        angles = None
        if u_rotation is not None:
            cache_key = (u_rotation, key[5], ut.num_rows)
            angles = angles_cache.get(cache_key)
            if angles is None:
                lat, lon = _lat_lon_columns(ut)
                angles = _grid_north_angle(u_rotation, lat, lon)
                angles_cache[cache_key] = angles
        matched += 1
        yield _names.apply(
            _combine(ut, vt, value_name, keep_components, angles), naming, lons
        )
    leftovers = [
        f"{labels[label]} at {key[:5]} has no {labels['v' if label == 'u' else 'u']}"
        for label in pending
        for key in pending[label]
    ]
    if leftovers:
        shown = "; ".join(leftovers[:5]) + (
            f"; ... ({len(leftovers)} in all)" if len(leftovers) > 5 else ""
        )
        raise ValueError(
            f"fields without a partner (level, level type, time, step, member): {shown}"
        )
    if not matched:
        raise ValueError(f"no {u!r} or {v!r} field found")


@dataclass(frozen=True)
class _Rotation:
    """What the rotation of the winds of a grid depends on (hashable: the angles are cached per rotation)."""

    grid_type: str
    #: reference longitude (degrees): LoV, the orientation of the grid, or the longitude of the rotated pole
    lon0: float = 0.0
    #: the cone constant n (lambert) or +/-1 (polar stereographic)
    factor: float = 0.0
    #: latitude of the rotated north pole (degrees, rotated_ll)
    pole_lat: float = 0.0


def _describe(rotation: _Rotation | None) -> str:
    return (
        "earth-relative"
        if rotation is None
        else f"grid-relative ({rotation.grid_type})"
    )


def _rotation_from_keys(get: Callable[[str], Any]) -> _Rotation | None:
    """The rotation to east / north of the winds of a grid, None if they are earth-relative (or need none)."""
    flag = get("uvRelativeToGrid")
    if (
        flag is None
    ):  # some templates (polar stereographic) have no such alias: bit 5 of the flags is the flag
        components = get("resolutionAndComponentFlags")
        flag = 1 if components is not None and int(components) & 8 else 0
    if flag != 1:
        return None
    grid_type = get("gridType")
    if grid_type in _EARTH_RELATIVE_GRIDS or grid_type == "mercator":
        return None
    if grid_type not in _ROTATED_GRIDS:
        raise ValueError(
            f"winds are grid-relative (uvRelativeToGrid=1 on a {grid_type} grid): their components follow the axes "
            "of the projection, not east and north, and gribtoarrow can only rotate them on the "
            f"{', '.join(sorted(_ROTATED_GRIDS))} grids (mercator and regular / reduced lat/lon and Gaussian "
            "grids need no rotation)"
        )

    def need(name: str) -> float:
        value = get(name)
        if value is None:
            raise ValueError(
                f"rotating the grid-relative winds of a {grid_type} grid needs the GRIB key {name!r}, which is missing"
            )
        return float(value)

    if grid_type == "lambert":
        lov = need("LoVInDegrees")
        lat1 = math.radians(need("Latin1InDegrees"))
        lat2 = math.radians(need("Latin2InDegrees"))
        if math.isclose(lat1, lat2):
            n = math.sin(lat1)
        else:
            n = math.log(math.cos(lat1) / math.cos(lat2)) / math.log(
                math.tan(math.pi / 4 + lat2 / 2) / math.tan(math.pi / 4 + lat1 / 2)
            )
        return _Rotation("lambert", lon0=lov, factor=n)
    if grid_type == "polar_stereographic":
        orientation = need("orientationOfTheGridInDegrees")
        flag = int(need("projectionCentreFlag"))
        return _Rotation(
            "polar_stereographic",
            lon0=orientation,
            factor=-1.0 if flag & 128 else 1.0,
        )
    south_lat = need("latitudeOfSouthernPoleInDegrees")
    south_lon = need("longitudeOfSouthernPoleInDegrees")
    return _Rotation("rotated_ll", lon0=south_lon + 180.0, pole_lat=-south_lat)


_ROTATED_GRIDS = frozenset({"lambert", "polar_stereographic", "rotated_ll"})


def _rotation(field: Any) -> _Rotation | None:
    try_get_key = getattr(field, "try_get_key", None)
    if try_get_key is None:  # Zarr fields: no projection keys
        return None
    try:
        return _rotation_from_keys(try_get_key)
    except ValueError as error:
        raise ValueError(f"{field.variable!r}: {error}") from None


def _lat_lon_columns(table: pa.Table) -> tuple[pa.Array, pa.Array]:
    for lat, lon in _LAT_LON_COLUMNS:
        if lat in table.column_names and lon in table.column_names:
            return _as_float_array(table[lat]), _as_float_array(table[lon])
    raise ValueError(
        "rotating grid-relative winds needs the latitude and longitude of each point, but the table has none of "
        f"{', '.join(f'{a} / {b}' for a, b in _LAT_LON_COLUMNS)}"
    )


def _grid_north_angle(
    rotation: _Rotation, lat: pa.Array, lon: pa.Array
) -> tuple[pa.Array, pa.Array]:
    """(cos a, sin a), a being the angle clockwise from true north to the +y axis of the grid, at each point."""
    if rotation.grid_type == "rotated_ll":
        return _rotated_pole_angle(rotation, lat, lon)
    # the longitude difference wrapped to [-180, 180), in radians
    diff = pc.subtract(lon, rotation.lon0)
    diff = pc.subtract(
        diff, pc.multiply(pc.floor(pc.divide(pc.add(diff, 180.0), 360.0)), 360.0)
    )
    angle = pc.multiply(diff, rotation.factor * math.pi / 180.0)
    return pc.cos(angle), pc.sin(angle)


def _rotated_pole_angle(
    rotation: _Rotation, lat: pa.Array, lon: pa.Array
) -> tuple[pa.Array, pa.Array]:
    """The bearing of the rotated north pole N at each point: atan2(east . g, north . g), g = N - (N . P) P."""
    phi_n, lam_n = math.radians(rotation.pole_lat), math.radians(rotation.lon0)
    nx = math.cos(phi_n) * math.cos(lam_n)
    ny = math.cos(phi_n) * math.sin(lam_n)
    nz = math.sin(phi_n)
    phi, lam = pc.multiply(lat, math.pi / 180.0), pc.multiply(lon, math.pi / 180.0)
    sin_phi, cos_phi = pc.sin(phi), pc.cos(phi)
    sin_lam, cos_lam = pc.sin(lam), pc.cos(lam)
    px, py = pc.multiply(cos_phi, cos_lam), pc.multiply(cos_phi, sin_lam)
    dot = pc.add(
        pc.add(pc.multiply(px, nx), pc.multiply(py, ny)), pc.multiply(sin_phi, nz)
    )
    gx = pc.subtract(nx, pc.multiply(dot, px))
    gy = pc.subtract(ny, pc.multiply(dot, py))
    gz = pc.subtract(nz, pc.multiply(dot, sin_phi))
    east = pc.subtract(pc.multiply(cos_lam, gy), pc.multiply(sin_lam, gx))
    north = pc.add(
        pc.negate(
            pc.multiply(
                sin_phi, pc.add(pc.multiply(cos_lam, gx), pc.multiply(sin_lam, gy))
            )
        ),
        pc.multiply(cos_phi, gz),
    )
    angle = pc.atan2(east, north)
    return pc.cos(angle), pc.sin(angle)


def _rotate(
    u: pa.Array, v: pa.Array, cos_a: pa.Array, sin_a: pa.Array
) -> tuple[pa.Array, pa.Array]:
    """Grid-relative components to eastward / northward ones (nulls propagate)."""
    east = pc.add(pc.multiply(u, cos_a), pc.multiply(v, sin_a))
    north = pc.subtract(pc.multiply(v, cos_a), pc.multiply(u, sin_a))
    return east, north


def rotate_wind(
    u: Any, v: Any, latitudes: Any, longitudes: Any, grid: Any
) -> tuple[pa.Array, pa.Array]:
    """
    Rotates grid-relative wind components to eastward / northward ones.

    Winds of a projected grid flagged ``uvRelativeToGrid=1`` follow the axes of the grid. `wind` rotates them for
    you when it reads a GRIB reader; use this function for the other inputs (a table, Zarr, your own arrays).

    Parameters
    ----------
    u, v
        The grid-relative components (pyarrow arrays / chunked arrays, numpy arrays or lists), of the same length.
    latitudes, longitudes
        Geographic coordinates of the points, in degrees, as long as ``u`` (longitudes may be 0 to 360 or -180 to
        180).
    grid : GribMessage or Mapping
        A message (anything with ``try_get_key``), or a mapping of its GRIB keys: ``gridType``, ``uvRelativeToGrid``
        and the keys of the projection (``LoVInDegrees``, ``Latin1InDegrees``, ``Latin2InDegrees`` for lambert;
        ``orientationOfTheGridInDegrees``, ``projectionCentreFlag`` for polar_stereographic;
        ``latitudeOfSouthernPoleInDegrees``, ``longitudeOfSouthernPoleInDegrees`` for rotated_ll). A mapping
        without ``uvRelativeToGrid`` or ``resolutionAndComponentFlags`` is treated as grid-relative (calling this function asks for the rotation).

    Returns
    -------
    (pyarrow.Array, pyarrow.Array)
        The eastward and northward components (float64, nulls stay null). If no rotation applies (the winds are
        not grid-relative, or the grid is mercator or a regular / reduced lat/lon or Gaussian grid) they are ``u`` and
        ``v`` unchanged.

    Raises
    ------
    ValueError
        If the lengths differ, the winds are grid-relative on a grid which is not lambert, polar_stereographic,
        rotated_ll, or a key of the projection is missing.

    Notes
    -----
    With ``a`` the angle clockwise from true north to the +y axis of the grid at the point,
    ``u_e = u cos(a) + v sin(a)`` and ``v_e = -u sin(a) + v cos(a)``. For a Lambert grid ``a = n (lon - LoV)`` (n
    the cone constant), for a polar stereographic one ``a = +/-(lon - orientation)`` (minus for the south pole),
    and for rotated lat/lon the bearing of the rotated pole.

    Examples
    --------
    >>> grid = {"gridType": "lambert", "LoVInDegrees": 262.5,
    ...         "Latin1InDegrees": 38.5, "Latin2InDegrees": 38.5}
    >>> east, north = rotate_wind([10.0], [0.0], [38.5], [270.0], grid)  # east of LoV: the wind turns to the south
    """
    ua, va = _as_float_array(u), _as_float_array(v)
    lat, lon = _as_float_array(latitudes), _as_float_array(longitudes)
    if not len(ua) == len(va) == len(lat) == len(lon):
        raise ValueError(
            f"u, v, latitudes and longitudes have different lengths ({len(ua)}, {len(va)}, {len(lat)} and "
            f"{len(lon)})"
        )
    if isinstance(grid, Mapping):
        keys = grid

        def get(name: str) -> Any:
            if name == "uvRelativeToGrid" and not (
                name in keys or "resolutionAndComponentFlags" in keys
            ):
                return 1
            return keys.get(name)
    else:
        get = grid.try_get_key
    rotation = _rotation_from_keys(get)
    if rotation is None:
        return ua, va
    cos_a, sin_a = _grid_north_angle(rotation, lat, lon)
    return _rotate(ua, va, cos_a, sin_a)


def _plain(column: pa.ChunkedArray) -> pa.ChunkedArray:
    return column.cast(pa.string()) if pa.types.is_dictionary(column.type) else column


def _messages(
    table: pa.Table, name: str, variable: str
) -> tuple[pa.Table, dict[Any, tuple[int, int]]]:
    """The rows of a variable grouped by field (ordered by message_id) and the (start, count) of each key."""
    table = table.take(pc.sort_indices(table, sort_keys=[("message_id", "ascending")]))
    ids = table["message_id"].combine_chunks()
    n = len(ids)
    # the rows of a field are contiguous: a field starts where message_id changes
    changes = (
        pc.indices_nonzero(
            pc.not_equal(ids.slice(1), ids.slice(0, max(n - 1, 0)))
        ).to_pylist()
        if n
        else []
    )
    starts = [0, *(i + 1 for i in changes)] if n else []
    counts = [b - a for a, b in zip(starts, [*starts[1:], n])]
    keys = [c for c in _KEY_COLUMNS if c in table.column_names]
    firsts = (
        table.select(keys).take(pa.array(starts, pa.int64())).to_pydict()
        if keys
        else {}
    )
    found: dict[Any, tuple[int, int]] = {}
    for i, (start, count) in enumerate(zip(starts, counts)):
        key = tuple(firsts[k][i] for k in keys)
        if key in found:
            raise ValueError(
                f"several {variable!r} fields have the same {', '.join(keys)} {key}: the pairing with {name!r} is "
                "ambiguous (an ensemble needs a `member` column; read it through a reader, or add the column)"
            )
        found[key] = (start, count)
    return table, found


def _wind_table(table: pa.Table, u: str, v: str, keep_components: bool) -> pa.Table:
    table = _variables.strip(table)
    names = table.column_names
    value_name = next((n for n in _VALUE_COLUMNS if n in names), None)
    missing = [n for n in ("message_id", "shortName") if n not in names]
    if value_name is None or missing:
        raise ValueError(
            "the table needs the columns of to_table: message_id, shortName and Values (or value), "
            f"it has {names}"
        )
    short = (
        pc.cast(table["shortName"], pa.string())
        if pa.types.is_dictionary(table["shortName"].type)
        else table["shortName"]
    )
    sides: dict[str, tuple[pa.Table, dict[Any, tuple[int, int]]]] = {}
    for label, variable in (("u", u), ("v", v)):
        rows = table.filter(pc.equal(short, variable))
        if rows.num_rows == 0:
            raise ValueError(
                f"the data has no {variable!r} field (the {label} component)"
            )
        sides[label] = _messages(rows, "u" if label == "v" else "v", variable)
    (ut, ukeys), (vt, vkeys) = sides["u"], sides["v"]
    for label, mine, other, variable, other_variable in (
        ("u", ukeys, vkeys, u, v),
        ("v", vkeys, ukeys, v, u),
    ):
        lonely = [k for k in mine if k not in other]
        if lonely:
            raise ValueError(
                f"{len(lonely)} {variable!r} field(s) have no {other_variable!r} field with the same "
                f"{', '.join(c for c in _KEY_COLUMNS if c in names)}, e.g. {lonely[0]}"
            )
    # Rows of a pair are matched by position inside the two fields: the same grid / locations / shapes give the
    # same rows in the same order. A join on the coordinates would fail on nulls (surface level, distance beyond
    # max_distance) and floating point keys, so the positions are checked with the other columns instead.
    u_parts, v_parts = [], []
    for key, (start, count) in ukeys.items():
        vstart, vcount = vkeys[key]
        if vcount != count:
            raise ValueError(
                f"the u and v fields at {key} have {count} and {vcount} rows: they are not on the same points"
            )
        u_parts.append(ut.slice(start, count))
        v_parts.append(vt.slice(vstart, vcount))
    ut, vt = pa.concat_tables(u_parts), pa.concat_tables(v_parts)
    return _combine(ut, vt, value_name, keep_components)


def _combine(
    ut: pa.Table,
    vt: pa.Table,
    value_name: str,
    keep_components: bool,
    angles: tuple[pa.Array, pa.Array] | None = None,
) -> pa.Table:
    """The table of a u and a v table whose rows are the same points in the same order (checked)."""
    if ut.num_rows != vt.num_rows:
        raise ValueError(
            f"the u and v fields have {ut.num_rows} and {vt.num_rows} rows: they are not on the same points"
        )
    out = ut.drop_columns(
        [c for c in (*_PAIR_COLUMNS, value_name) if c in ut.column_names]
    )
    for name in out.column_names:
        a, b = _plain(ut[name]), _plain(vt[name])
        same = pc.or_(
            pc.and_(pc.is_null(a), pc.is_null(b)), pc.fill_null(pc.equal(a, b), False)
        )
        if not pc.all(same).as_py():
            raise ValueError(
                f"the u and v fields are not on the same points: column {name!r} differs"
            )
    us: Any = ut[value_name]
    vs: Any = vt[value_name]
    if angles is not None:
        us, vs = _rotate(_as_float_array(us), _as_float_array(vs), *angles)
    speed, direction = wind_from_components(us, vs)
    out = out.append_column("wind_speed", speed).append_column(
        "wind_direction", direction
    )
    if keep_components:
        out = out.append_column("u", us).append_column("v", vs)
    return out
