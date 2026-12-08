"""Timezone lookup for locations and UTC to local wall time conversion.

``to_local`` works on pyarrow arrays only. ``lookup`` needs the optional
dependency ``tzfpy`` (``pip install "gribtoarrow[timezones]"``); the module
itself imports without it.

Ocean points (and other points with no land timezone) return whatever tzfpy
returns for them, typically an ``Etc/GMT+N`` zone such as ``"Etc/GMT+3"``.
Out-of-range coordinates, nulls and NaN give null.

Example::

    from gribtoarrow import timezones

    names = timezones.lookup([51.5054, 40.7128], [0.0235, -74.006])
    # ["Europe/London", "America/New_York"]
    local = timezones.to_local(utc_times, names)  # naive timestamps, local wall time
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

_TZDATA_DIR = Path(__file__).resolve().parent / "_tzdata"

_MISSING_TZFPY = 'gribtoarrow.timezones.lookup needs the optional dependency tzfpy: pip install "gribtoarrow[timezones]"'


def bundled_tzdata_version() -> str:
    """Release of the IANA time zone database carried in the package, e.g. ``"2025b"``.

    Only Windows uses it: pyarrow has no timezone database there, so gribtoarrow points it at this copy. Linux and
    macOS use the operating system's database (kept current by the OS) and ignore it. Rules change a few times a year,
    so on Windows a ``to_local`` conversion can be wrong for a zone whose rules changed after this release. Upgrade
    gribtoarrow, or call ``pyarrow.set_timezone_db_path`` with a newer database, to fix that.
    """
    return (_TZDATA_DIR / "version").read_text(encoding="ascii").strip()


def _compute(name: str, *args: Any) -> Any:
    """Call a pyarrow compute function by name.

    Kernels such as ``local_timestamp`` are generated at import time, which type
    checkers cannot see, so they are called through ``call_function``.
    """
    return pc.call_function(name, list(args))


def _load_get_tz() -> Callable[[float, float], str]:
    """Import tzfpy's point lookup, raising a clear ImportError if it is absent."""
    try:
        from tzfpy import get_tz
    except ImportError as exc:
        raise ImportError(_MISSING_TZFPY) from exc
    return get_tz


def _as_array(values: Any) -> pa.Array:
    """Coerce pyarrow arrays, ChunkedArrays, lists, numpy arrays or Arrow-protocol objects to one Array."""
    if isinstance(values, pa.ChunkedArray):
        return values.combine_chunks()
    if isinstance(values, pa.Array):
        return values
    return pa.array(values)


def _as_float64(values: Any) -> pa.Array:
    arr = _as_array(values)
    if arr.type != pa.float64():
        arr = arr.cast(pa.float64())
    return arr


def lookup(lats: Any, lons: Any) -> pa.Array:
    """Return the IANA timezone name of each (lat, lon) point as a string array.

    Requires ``tzfpy``. Results are cached per unique (lat, lon) pair within the
    call, so repeated stations cost one lookup each. Null, NaN or out-of-range
    coordinates (latitude outside [-90, 90], longitude outside [-180, 180]) and
    points that tzfpy cannot place return null.

    Example::

        >>> timezones.lookup([51.5054], [0.0235]).to_pylist()
        ['Europe/London']
    """
    get_tz = _load_get_tz()
    lat_py = _as_float64(lats).to_pylist()
    lon_py = _as_float64(lons).to_pylist()
    if len(lat_py) != len(lon_py):
        raise ValueError(
            f"lats and lons must have the same length, got {len(lat_py)} and {len(lon_py)}"
        )

    cache: dict[tuple[float, float], str | None] = {}
    out: list[str | None] = []
    for lat, lon in zip(lat_py, lon_py):
        # NaN fails the chained comparison, so it is caught by the range check
        if (
            lat is None
            or lon is None
            or not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0)
        ):
            out.append(None)
            continue
        key = (lat, lon)
        if key not in cache:
            # tzfpy takes (longitude, latitude) and returns "" when no zone covers the point
            name = get_tz(lon, lat)
            cache[key] = name or None
        out.append(cache[key])
    return pa.array(out, type=pa.string())


def _to_local_one(ts_utc: pa.Array, tz: str) -> pa.Array:
    """Local wall time (naive) of UTC instants in one timezone."""
    unit = ts_utc.type.unit
    return _compute("local_timestamp", ts_utc.cast(pa.timestamp(unit, tz=tz)))


def to_local(timestamps: Any, tz: str | Any) -> pa.Array:
    """Convert UTC timestamps to the local wall time of a timezone.

    ``timestamps`` must be a pyarrow timestamp array. Naive timestamps are
    treated as UTC; tz-aware timestamps are converted from their instant. The
    result is a naive ``timestamp`` array with the same unit as the input.
    UTC to local conversion is never ambiguous, so DST transitions need no
    extra options.

    ``tz`` is either one IANA name for every row, or an array of names of the
    same length (null names give null rows). Rows are grouped by unique name,
    so the cost is one pyarrow conversion per distinct timezone.

    Example::

        >>> ts = pa.array([datetime(2024, 7, 1, 9)], pa.timestamp("s"))
        >>> timezones.to_local(ts, "Europe/London").to_pylist()
        [datetime.datetime(2024, 7, 1, 10, 0)]
    """
    ts = _as_array(timestamps)
    if not pa.types.is_timestamp(ts.type):
        raise TypeError(f"timestamps must be a pyarrow timestamp array, got {ts.type}")
    unit = ts.type.unit
    out_type = pa.timestamp(unit)
    # the stored value is always the UTC instant, so a UTC tag only labels it
    ts_utc = ts.cast(pa.timestamp(unit, tz="UTC"))

    if isinstance(tz, str):
        return _to_local_one(ts_utc, tz)
    if tz is None:
        raise TypeError("tz must be an IANA timezone name or an array of names")

    names = _as_array(tz)
    if not pa.types.is_string(names.type) and not pa.types.is_large_string(names.type):
        names = names.cast(pa.string())
    if len(names) != len(ts_utc):
        raise ValueError(
            f"tz has {len(names)} entries but there are {len(ts_utc)} timestamps"
        )
    if len(ts_utc) == 0:
        return pa.array([], type=out_type)

    encoded = _compute("dictionary_encode", names)
    codes = encoded.indices
    row_parts: list[pa.Array] = []
    value_parts: list[pa.Array] = []
    for code, name in enumerate(encoded.dictionary.to_pylist()):
        rows = _compute(
            "indices_nonzero", _compute("equal", codes, code).fill_null(False)
        )
        if len(rows) == 0:
            continue
        row_parts.append(rows)
        value_parts.append(_to_local_one(ts_utc.take(rows), name))

    null_rows = _compute("indices_nonzero", _compute("is_null", codes))
    if len(null_rows) > 0:
        row_parts.append(null_rows)
        value_parts.append(pa.nulls(len(null_rows), type=out_type))

    # every input row appears exactly once across the parts, so sorting the
    # row positions puts the values back in the original order
    all_rows = pa.concat_arrays(row_parts)
    values = pa.concat_arrays(value_parts)
    return values.take(_compute("sort_indices", all_rows))
