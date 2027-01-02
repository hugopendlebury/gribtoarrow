"""`ZarrReader`: CF style Zarr stores (v2 and v3) read as `Field`s, behind the same interface as `GribReader`.

A *field* is one horizontal 2-D slice of a variable (the whole grid) at fixed values of every other dimension (time,
level, member, lead time ...). Fields are enumerated lazily from the metadata (no data is read), and the chunks a
field needs are fetched with `Store.get_many`, decoded by the native core (`_core.ZarrArray`) and kept in a byte
bounded LRU cache, so reading all the levels of an ARCO style 3-D chunk fetches and decodes it once.

Conventions (the same output as ``xarray.open_zarr(..., decode_cf=True, mask_and_scale=True)``):

* ``get_data`` has the columns ``Latitudes``, ``Longitudes`` and ``Values``, all float64, exactly like
  ``GribMessage.get_data``. The rows are the C order of the *spatial dimensions of the variable as stored* (for
  dimensions ``(time, latitude, longitude)`` that is latitude-major, for ``(time, longitude, latitude)`` longitude-major).
  Latitudes / longitudes are the coordinates as stored (no wrapping to 0..360 or -180..180).
* A missing value is a null in ``Values`` (as in GRIB): the ``_FillValue`` / ``missing_value`` attributes, the array
  ``fill_value`` of Zarr v2 arrays (xarray's default), NaN, and chunks absent from the store.
* ``scale_factor`` / ``add_offset`` are applied as ``raw * scale + offset`` in float64 (xarray does the same).
"""

from __future__ import annotations

import copy
import datetime
import hashlib
import itertools
import json
import math
import os
import re
import threading
from collections import OrderedDict
from collections.abc import Iterator, Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any, Literal

import pyarrow as pa
import pyarrow.compute as _pc

from . import (
    _coords,
    _core,
    _gridio,
    _longitudes,
    _missing,
    _variables,
    _zarr_locations,
)
from . import _names as colnames
from . import geometry as _geometry
from . import grid as _grid
from . import h3 as _h3
from ._core import ArrowGenericException
from ._located import (
    Head,
    Located,
    LocationOptions,
    data_in_shapes,
    data_with_locations,
    repeat,
    repeat_string,
)
from ._longitudes import Longitudes
from ._missing import Missing
from ._names import ColumnNames
from ._reader import (
    _EPOCH,
    _ID_FIELDS,
    TableLike,
    _BaseReader,
    _predicate,
    _prepend_identity,
    _to_table,
)
from ._stores import Store, open_store
from ._variables import VariableNames
from ._zarr_partial import (
    DEFAULT_PARTIAL_THRESHOLD,
    PartialRequest,
    _Planner,
    cell_geometry,
)
from ._zarr_where import PUSHABLE, Constraint, SortedViews, push

__all__ = ["ZarrField", "ZarrReader"]

#: pyarrow.compute functions are generated at import time, which the type checkers can not see
pc: Any = _pc

_NUMERIC_DTYPES = frozenset(
    {"float16", "float32", "float64", "int8", "int16", "int32", "int64", "uint8", "uint16", "uint32", "uint64"}
)

_UNIT_US: dict[str, int] = {}
for _names, _us in (
    (("day", "days", "d"), 86_400_000_000),
    (("hour", "hours", "hr", "hrs", "h"), 3_600_000_000),
    (("minute", "minutes", "min", "mins", "m"), 60_000_000),
    (("second", "seconds", "sec", "secs", "s"), 1_000_000),
    (("millisecond", "milliseconds", "ms"), 1_000),
    (("microsecond", "microseconds", "us"), 1),
):
    for _name in _names:
        _UNIT_US[_name] = _us
#: ``"m"`` is minutes in a CF time unit but too ambiguous to take as a lead time unit on its own
_LEAD_UNITS = {k: v for k, v in _UNIT_US.items() if k not in ("m", "d", "us", "ms")}
_CALENDARS = frozenset({"standard", "gregorian", "proleptic_gregorian"})

_LAT_NAMES = frozenset({"latitude", "lat", "latitudes", "nav_lat", "xlat", "grid_latitude_2d"})
_LON_NAMES = frozenset({"longitude", "lon", "longitudes", "nav_lon", "xlong", "xlon", "grid_longitude_2d"})
_LAT_UNITS = frozenset({"degrees_north", "degree_north", "degrees_n", "degree_n", "degreen", "degreesn"})
_LON_UNITS = frozenset({"degrees_east", "degree_east", "degrees_e", "degree_e", "degreee", "degreese"})
_PROJECTED_NAMES = frozenset(
    {"x", "y", "xc", "yc", "projection_x_coordinate", "projection_y_coordinate", "projection_x", "projection_y"}
)
_MEMBER_NAMES = frozenset({"number", "member", "members", "realization", "ensemble", "ens", "member_id", "perturbation"})
_TIME_NAMES = frozenset({"time", "valid_time", "init_time", "forecast_reference_time", "reference_time"})

_SINCE = re.compile(r"^\s*([A-Za-z]+)\s+since\s+(.+?)\s*$", re.IGNORECASE)
_ORIGIN = re.compile(
    r"^(\d{1,4})-(\d{1,2})-(\d{1,2})(?:[ T]+(\d{1,2}):(\d{1,2})(?::(\d{1,2})(?:\.(\d+))?)?)?\s*(Z|UTC|GMT|[+-]\d{2}:?\d{2})?$",
    re.IGNORECASE,
)

_DEFAULT_CACHE_BYTES = 512 * 2**20


# ---------------------------------------------------------------------------------------------------------------------
# arrow helpers (numpy is not a dependency)
# ---------------------------------------------------------------------------------------------------------------------


def _arange(n: int) -> pa.Array:
    """``0 .. n-1`` as int64."""
    if n <= 0:
        return pa.array([], pa.int64())
    return pc.subtract(pc.cumulative_sum(pa.repeat(pa.scalar(1, pa.int64()), n)), 1)


def _flat(values: Any) -> pa.Array:
    if isinstance(values, pa.ChunkedArray):
        values = values.combine_chunks() if values.num_chunks != 1 else values.chunk(0)
    return values


def _nan_to_null(values: pa.Array) -> pa.Array:
    return pc.if_else(pc.is_nan(values), pa.scalar(None, values.type), values)


def _buffer_bytes(values: pa.Array) -> bytes:
    values = values.cast(pa.float64())
    return bytes(values.buffers()[1])[: len(values) * 8] if len(values) else b""


# ---------------------------------------------------------------------------------------------------------------------
# CF time decoding
# ---------------------------------------------------------------------------------------------------------------------


def _parse_origin(text: str) -> int:
    """Microseconds since 1970-01-01 (UTC) of the reference date of a CF time unit."""
    match = _ORIGIN.match(text.strip())
    if match is None:
        raise ValueError(f"Cannot parse the reference date {text!r} of a CF time unit")
    year, month, day, hour, minute, second, fraction, zone = match.groups()
    micro = int((fraction or "0").ljust(6, "0")[:6])
    moment = datetime.datetime(
        int(year), int(month), int(day), int(hour or 0), int(minute or 0), int(second or 0), micro
    )
    if zone and zone.upper() not in ("Z", "UTC", "GMT"):
        sign = 1 if zone[0] == "+" else -1
        digits = zone[1:].replace(":", "")
        moment -= sign * datetime.timedelta(hours=int(digits[:2]), minutes=int(digits[2:]))
    return (moment - _EPOCH) // datetime.timedelta(microseconds=1)


def _since_units(attrs: Mapping[str, Any]) -> tuple[int, int] | None:
    """``(microseconds per unit, origin in microseconds since the epoch)`` for ``"<unit> since <date>"``."""
    units = attrs.get("units")
    if not isinstance(units, str):
        return None
    match = _SINCE.match(units)
    if match is None:
        return None
    unit = match.group(1).lower()
    if unit not in _UNIT_US:
        raise ValueError(f"Unsupported CF time unit {unit!r} in {units!r}")
    calendar = str(attrs.get("calendar", attrs.get("calendar_type", "standard"))).lower()
    if calendar not in _CALENDARS:
        raise ValueError(
            f"Unsupported calendar {calendar!r} in {units!r}: only {', '.join(sorted(_CALENDARS))} are supported"
        )
    return _UNIT_US[unit], _parse_origin(match.group(2))


def _lead_units(attrs: Mapping[str, Any]) -> int | None:
    """Microseconds per unit for time spans (units without ``since``, e.g. ``hours``), else None."""
    units = attrs.get("units")
    if not isinstance(units, str):
        return None
    return _LEAD_UNITS.get(units.strip().lower())


def _scaled_us(values: pa.Array, factor: int) -> pa.Array:
    """Numbers in a unit of ``factor`` microseconds as int64 microseconds (NaN / null stay null)."""
    if pa.types.is_floating(values.type):
        values = _nan_to_null(values.cast(pa.float64()))
        return pc.round(pc.multiply(values, float(factor))).cast(pa.int64())
    return pc.multiply(values.cast(pa.int64()), factor)


def _decode_datetimes(values: pa.Array, scale: int, origin: int) -> pa.Array:
    return pc.add(_scaled_us(values, scale), origin).cast(pa.timestamp("us"))


def _decode_timedeltas(values: pa.Array, scale: int) -> pa.Array:
    return _scaled_us(values, scale).cast(pa.duration("us"))


# ---------------------------------------------------------------------------------------------------------------------
# metadata
# ---------------------------------------------------------------------------------------------------------------------


def _json(data: bytes | None) -> Any:
    return None if data is None else json.loads(data)


def _load_metadata(store: Store) -> tuple[int, dict[str, tuple[dict[str, Any], dict[str, Any]]]]:
    """``(zarr_format, {array path: (array metadata, attributes)})`` of a store.

    Consolidated metadata (v2 ``.zmetadata``, v3 ``zarr.json`` with ``consolidated_metadata``) is used when there is
    any; otherwise the store is listed (``Store.list_prefix``) and every ``.zarray`` / ``zarr.json`` read.
    """
    consolidated = _json(store.get(".zmetadata"))
    if consolidated is not None:
        entries = consolidated["metadata"]
        arrays: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {}
        for key, meta in entries.items():
            if key == ".zarray" or key.endswith("/.zarray"):
                path = key[: -len(".zarray")].rstrip("/")
                arrays[path] = (meta, entries.get(f"{path}/.zattrs" if path else ".zattrs", {}))
        return 2, arrays

    root = _json(store.get("zarr.json"))
    if root is not None:
        if root.get("node_type") == "array":
            raise ValueError("The store is a single Zarr array; open its parent group instead")
        meta = (root.get("consolidated_metadata") or {}).get("metadata")
        if meta is not None:
            return 3, {
                path: (node, node.get("attributes") or {}) for path, node in meta.items() if node.get("node_type") == "array"
            }
        return 3, _walk(store, 3)

    if store.get(".zgroup") is not None or store.get(".zarray") is not None:
        return 2, _walk(store, 2)
    raise ValueError(
        "Not a Zarr store: found none of .zmetadata, zarr.json or .zgroup at the root. "
        "(Is the URL the store root?)"
    )


def _walk(store: Store, zarr_format: int) -> dict[str, tuple[dict[str, Any], dict[str, Any]]]:
    """Metadata of a store without consolidated metadata, found by listing its keys."""
    try:
        keys = store.list_prefix("")
    except NotImplementedError:
        raise ValueError(
            f"{store!r} has no consolidated metadata and cannot list its keys, so the arrays can not be found. "
            "Consolidate the metadata (zarr.consolidate_metadata) or use a local, GCS, S3 or fsspec store."
        ) from None
    suffix = ".zarray" if zarr_format == 2 else "zarr.json"
    wanted = [k for k in keys if k == suffix or k.endswith("/" + suffix)]
    requests = [(k, None, None) for k in wanted]
    if zarr_format == 2:
        requests += [(k[: -len(".zarray")] + ".zattrs", None, None) for k in wanted]
    results = store.get_many(requests)
    arrays: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {}
    for i, key in enumerate(wanted):
        meta = _json(results[i])
        if meta is None:
            continue
        if zarr_format == 2:
            attrs = _json(results[len(wanted) + i]) or {}
            arrays[key[: -len(".zarray")].rstrip("/")] = (meta, attrs)
        elif meta.get("node_type") == "array":
            arrays[key[: -len("zarr.json")].rstrip("/")] = (meta, meta.get("attributes") or {})
    return arrays


class _Array:
    """The metadata of one array and its native decoder."""

    def __init__(self, path: str, meta: dict[str, Any], attrs: dict[str, Any], zarr_format: int) -> None:
        self.path = path
        self.group, _, self.name = path.rpartition("/")
        self.attrs = attrs
        self.zarr_format = zarr_format
        self.error: str | None = None
        self.core: Any = None
        self.shape: tuple[int, ...] = tuple(meta.get("shape", ()))
        names: Sequence[str | None] | None = None
        try:
            self.core = _core.ZarrArray.from_json(json.dumps(meta), zarr_format)
        except Exception as e:  # noqa: BLE001 - an unsupported array only matters if it is used
            self.error = str(e)
        if self.core is not None:
            self.shape = tuple(self.core.shape)
            names = self.core.dimension_names if zarr_format == 3 else attrs.get("_ARRAY_DIMENSIONS")
            self.chunks = tuple(self.core.chunks)
            self.grid = tuple(self.core.chunk_grid_shape)
            self.dtype = self.core.output_dtype
            if self.core.order != "C":
                self.error = f"order {self.core.order!r} is not supported"
        else:
            names = meta.get("dimension_names") if zarr_format == 3 else attrs.get("_ARRAY_DIMENSIONS")
            self.chunks = self.grid = ()
            self.dtype = str(meta.get("dtype", meta.get("data_type", "?")))
        dims: list[str] = []
        for i in range(len(self.shape)):
            name = names[i] if names is not None and i < len(names) else None
            dims.append(name or f"dim_{i}")
        self.dims: tuple[str, ...] = tuple(dims)
        strides = [1] * len(self.chunks)
        for i in range(len(self.chunks) - 2, -1, -1):
            strides[i] = strides[i + 1] * self.chunks[i + 1]
        self.strides = tuple(strides)
        # the unit of reading: a chunk, or an inner chunk of a shard (see _zarr_partial)
        self.sharded = False
        self.partial = False
        self.cell: tuple[int, ...] = self.chunks
        self.cell_grid: tuple[int, ...] = self.grid
        self.cell_strides: tuple[int, ...] = self.strides
        self.inner_count: tuple[int, ...] = tuple(1 for _ in self.chunks)
        self.index_range: tuple[int, int] = (0, 0)
        if self.core is not None and self.error is None:
            geometry = cell_geometry(self.core, self.chunks, self.shape)
            self.sharded = geometry["sharded"]
            self.cell, self.cell_grid = geometry["cell"], geometry["cell_grid"]
            self.cell_strides, self.inner_count = geometry["cell_strides"], geometry["inner_count"]
            self.partial = bool(self.core.supports_blosc_partial)
            if self.sharded:
                self.index_range = tuple(self.core.shard_index_range(None))  # type: ignore[assignment]

        # missing values
        fill = self.core.fill_value if self.core is not None else None
        self.sentinels: list[float | int] = []
        attr_fills = [
            v for v in (attrs.get("_FillValue"), attrs.get("missing_value")) if isinstance(v, (int, float)) and not isinstance(v, bool)
        ]
        self.mask_fill = self.zarr_format == 2 or (
            fill is not None and any(v == fill for v in attr_fills if not math.isnan(v))
        )
        for v in attr_fills:
            if not math.isnan(v) and not (self.mask_fill and fill is not None and v == fill):
                self.sentinels.append(v)

        scale = attrs.get("scale_factor")
        offset = attrs.get("add_offset")
        self.scale = float(scale) if isinstance(scale, (int, float)) else None
        self.offset = float(offset) if isinstance(offset, (int, float)) else None

    @property
    def is_numeric(self) -> bool:
        return self.core is not None and self.error is None and self.dtype in _NUMERIC_DTYPES

    def require(self) -> None:
        if self.core is None or self.error is not None:
            raise ValueError(f"Array {self.path!r} is not supported: {self.error}")

    def key(self, coords: Sequence[int]) -> str:
        key = self.core.chunk_key(list(coords))
        return f"{self.path}/{key}" if self.path else key

    def finish(self, raw: pa.Array) -> pa.Array:
        """Raw decoded values (missing values already null where the core masked them) as the float64 of the table."""
        for sentinel in self.sentinels:
            raw = pc.if_else(pc.equal(raw, pa.scalar(sentinel, raw.type)), pa.scalar(None, raw.type), raw)
        if self.scale is not None or self.offset is not None:
            values = raw.cast(pa.float64())
            if self.scale is not None:
                values = pc.multiply(values, self.scale)
            if self.offset is not None:
                values = pc.add(values, self.offset)
            if raw.type == pa.float32():  # xarray computes in place in the type of the data
                values = values.cast(pa.float32()).cast(pa.float64())
            raw = values
        if pa.types.is_floating(raw.type):
            raw = _nan_to_null(raw)
        return raw if raw.type == pa.float64() else raw.cast(pa.float64())


# ---------------------------------------------------------------------------------------------------------------------
# chunk cache and chunk access
# ---------------------------------------------------------------------------------------------------------------------


class _ChunkCache:
    """A thread safe LRU of decoded chunks, bounded by bytes, with in-flight de-duplication: threads asking for a
    chunk which another thread is already fetching wait for it instead of fetching it again."""

    def __init__(self, max_bytes: int) -> None:
        self.max_bytes = max_bytes
        self._lock = threading.Lock()
        self._items: OrderedDict[Any, pa.Array] = OrderedDict()
        self._inflight: dict[Any, Future[pa.Array]] = {}
        self.nbytes = 0
        self.hits = 0
        self.misses = 0

    def claim(self, key: Any) -> tuple[str, Any]:
        """``("hit", array)``, ``("wait", future)`` (someone else loads it) or ``("own", future)`` (you load it)."""
        with self._lock:
            found = self._items.get(key)
            if found is not None:
                self._items.move_to_end(key)
                self.hits += 1
                return "hit", found
            pending = self._inflight.get(key)
            if pending is not None:
                self.hits += 1
                return "wait", pending
            self.misses += 1
            future: Future[pa.Array] = Future()
            self._inflight[key] = future
            return "own", future

    def peek(self, key: Any) -> pa.Array | None:
        """The decoded chunk if it is cached (never waits for one being loaded)."""
        with self._lock:
            found = self._items.get(key)
            if found is not None:
                self._items.move_to_end(key)
                self.hits += 1
            return found

    def put(self, key: Any, value: pa.Array) -> None:
        size = value.nbytes
        with self._lock:
            future = self._inflight.pop(key)
            if size <= self.max_bytes:
                self._items[key] = value
                self.nbytes += size
                while self.nbytes > self.max_bytes and len(self._items) > 1:
                    _, evicted = self._items.popitem(last=False)
                    self.nbytes -= evicted.nbytes
        future.set_result(value)

    def fail(self, key: Any, error: BaseException) -> None:
        with self._lock:
            future = self._inflight.pop(key, None)
        if future is not None:
            future.set_exception(error)

    def __len__(self) -> int:
        return len(self._items)


class _Source:
    """Fetches and decodes the chunks of arrays: the store, the cache and a pool for the decoding."""

    def __init__(self, store: Store, cache_bytes: int, max_workers: int, partial_threshold: float) -> None:
        self.store = store
        self.cache = _ChunkCache(cache_bytes)
        self.planner = _Planner(self, partial_threshold)
        self.max_workers = max(1, max_workers)
        self._pool: ThreadPoolExecutor | None = None
        self._pool_lock = threading.Lock()

    def _executor(self) -> ThreadPoolExecutor:
        with self._pool_lock:
            if self._pool is None:
                self._pool = ThreadPoolExecutor(max_workers=self.max_workers, thread_name_prefix="gribtoarrow-zarr")
            return self._pool

    @staticmethod
    def _decode(array: _Array, data: bytes | None, masked: bool) -> pa.Array:
        decoded = array.core.decode_chunk(data, bool(masked and array.mask_fill))
        return _flat(pa.table(decoded).column(0))

    def load(self, array: _Array, coords: Sequence[tuple[int, ...]], masked: bool, use_cache: bool) -> list[pa.Array]:
        """The decoded chunks (flat, C order) at ``coords``; a chunk absent from the store is all fill."""
        if array.sharded:  # only the inner chunks wanted are read, not the whole shards
            return self.planner.load_cells(array, coords, masked, use_cache)
        out: list[pa.Array | None] = [None] * len(coords)
        owned: list[tuple[int, Any]] = []
        waiting: list[tuple[int, Future[pa.Array]]] = []
        for i, c in enumerate(coords):
            if not use_cache:
                owned.append((i, None))
                continue
            key = (array.path, c, masked)
            kind, value = self.cache.claim(key)
            if kind == "hit":
                out[i] = value
            elif kind == "wait":
                waiting.append((i, value))
            else:
                owned.append((i, key))
        if owned:
            try:
                datas = self.store.get_many([(array.key(coords[i]), None, None) for i, _ in owned])
                if len(owned) == 1:
                    decoded = [self._decode(array, datas[0], masked)]
                else:
                    pool = self._executor()
                    decoded = list(pool.map(lambda d: self._decode(array, d, masked), datas))
            except BaseException as error:
                for _, key in owned:
                    if key is not None:
                        self.cache.fail(key, error)
                raise
            for (i, key), chunk in zip(owned, decoded):
                out[i] = chunk
                if key is not None:
                    self.cache.put(key, chunk)
        for i, future in waiting:
            out[i] = future.result()
        return out  # type: ignore[return-value]

    def plane(
        self, array: _Array, fixed: Mapping[int, int], free: Sequence[int], *, masked: bool = True, use_cache: bool = True
    ) -> pa.Array:
        """The values of ``array`` with the dimensions in ``fixed`` (position -> index) fixed and the ``free`` ones
        (ascending positions, at most 2) kept, flat in the C order of the free dimensions."""
        array.require()
        if len(free) > 2:
            raise NotImplementedError("Reading more than 2 free dimensions is not supported")
        free = list(free)
        cs, shape, grid, strides = array.cell, array.shape, array.cell_grid, array.cell_strides
        base_coords = [fixed[d] // cs[d] if d in fixed else 0 for d in range(len(shape))]
        combos = list(itertools.product(*[range(grid[f]) for f in free]))
        coord_list = []
        for combo in combos:
            c = list(base_coords)
            for f, v in zip(free, combo):
                c[f] = v
            coord_list.append(tuple(c))
        chunks = self.load(array, coord_list, masked, use_cache)
        base = sum((fixed[d] % cs[d]) * strides[d] for d in fixed)
        blocks = []
        for combo, chunk in zip(combos, chunks):
            ext = [min(cs[f], shape[f] - c * cs[f]) for f, c in zip(free, combo)]
            blocks.append(_extract(chunk, base, ext, [strides[f] for f in free], [cs[f] for f in free]))
        return _combine(blocks, [shape[f] for f in free], [cs[f] for f in free], [grid[f] for f in free])

    def gather(self, requests: Sequence[PartialRequest]) -> list[pa.Array]:
        """The raw values at the points of each request, reading only the blocks / inner chunks that hold them."""
        return self.planner.gather(requests)

    def read_all(self, array: _Array) -> pa.Array:
        """A whole coordinate array (at most 2-D), flat; values as stored (nothing masked)."""
        return self.plane(array, {}, range(len(array.shape)), masked=False, use_cache=False)


def _extract(chunk: pa.Array, base: int, ext: list[int], strides: list[int], sizes: list[int]) -> pa.Array:
    """The block of a chunk (flat, C order) at offset ``base`` over the free dimensions of extent ``ext``."""
    if not ext:
        return chunk.slice(base, 1)
    if len(ext) == 1:
        if strides[0] == 1:
            return chunk.slice(base, ext[0])
        return chunk.take(pc.add(pc.multiply(_arange(ext[0]), strides[0]), base))
    (ep, eq), (sp, sq) = ext, strides
    if sq == 1 and ep == 1:
        return chunk.slice(base, eq)
    if sq == 1 and sp == sizes[1] and eq == sizes[1]:
        return chunk.slice(base, ep * eq)
    k = _arange(ep * eq)
    r = pc.divide(k, eq)
    c = pc.subtract(k, pc.multiply(r, eq))
    return chunk.take(pc.add(pc.add(pc.multiply(r, sp), pc.multiply(c, sq)), base))


def _combine(blocks: list[pa.Array], shape: list[int], sizes: list[int], grid: list[int]) -> pa.Array:
    """Put the blocks of the chunks (row major over the chunk grid) together in the C order of ``shape``."""
    if len(blocks) == 1:
        return blocks[0]
    joined = pa.concat_arrays(blocks)
    if len(shape) == 1:
        return joined
    ny, nx = shape
    ch, cw = sizes
    k = _arange(ny * nx)
    r = pc.divide(k, nx)
    c = pc.subtract(k, pc.multiply(r, nx))
    cy = pc.divide(r, ch)
    cx = pc.divide(c, cw)
    h = pc.min_element_wise(pc.subtract(ny, pc.multiply(cy, ch)), ch)
    w = pc.min_element_wise(pc.subtract(nx, pc.multiply(cx, cw)), cw)
    pos = pc.add(
        pc.add(pc.multiply(pc.multiply(cy, ch), nx), pc.multiply(pc.multiply(h, cx), cw)),
        pc.add(pc.multiply(pc.subtract(r, pc.multiply(cy, ch)), w), pc.subtract(c, pc.multiply(cx, cw))),
    )
    return joined.take(pos)


# ---------------------------------------------------------------------------------------------------------------------
# CF structure of a variable
# ---------------------------------------------------------------------------------------------------------------------


def _name_of(array: _Array) -> str:
    return array.name.lower()


def _is_lat(array: _Array) -> bool:
    a = array.attrs
    return (
        _name_of(array) in _LAT_NAMES
        or a.get("standard_name") == "latitude"
        or str(a.get("units", "")).lower() in _LAT_UNITS
    )


def _is_lon(array: _Array) -> bool:
    a = array.attrs
    return (
        _name_of(array) in _LON_NAMES
        or a.get("standard_name") == "longitude"
        or str(a.get("units", "")).lower() in _LON_UNITS
    )


_RADIAN_UNITS = frozenset({"radian", "radians", "rad"})


def _latitude_problem(array: _Array, values: pa.Array) -> str | None:
    """Why the latitude coordinate ``array`` (decoded to ``values``) is not a latitude in degrees, else None.

    CF requires latitude in degrees north, -90..90, and the reader relies on it (GRIB always stores it so). A store can
    still label something else ``lat``: radians, a colatitude (0 at the north pole) or the latitude of a rotated pole
    grid. Values alone can not always tell (a colatitude from 0 to 60 looks like a latitude), so the attributes are
    checked first and the values only where they prove it (beyond +-90)."""
    a = array.attrs
    if str(a.get("units", "")).strip().lower() in _RADIAN_UNITS:
        return "its units are radians"
    labels = " ".join(str(x).lower() for x in (array.name, a.get("standard_name", ""), a.get("long_name", "")))
    if "colat" in labels:
        return "it is a colatitude"
    if a.get("standard_name") == "grid_latitude":
        return "it is the latitude of a rotated pole grid (standard_name 'grid_latitude'), not the true latitude"
    bad = pc.fill_null(pc.or_(pc.less(values, -90.0), pc.greater(values, 90.0)), False)  # NaN compares False
    count = pc.sum(pc.cast(bad, pa.int64())).as_py() or 0
    if count:
        first = pc.filter(values, bad)[0].as_py()
        return f"{count} of its values are outside [-90, 90] (the first is {first!r})"
    return None


def _is_projected(name: str, array: _Array | None) -> bool:
    if name.lower() in _PROJECTED_NAMES:
        return True
    if array is not None:
        a = array.attrs
        return str(a.get("standard_name", "")).startswith(("projection_", "grid_")) or a.get("axis") in ("X", "Y")
    return False


class _Grid:
    """The latitudes and longitudes (flat, in the C order of the variable's spatial dimensions) of a variable."""

    def __init__(self, lat: pa.Array, lon: pa.Array, shape: tuple[int, ...], identity: bytes) -> None:
        self.lat = lat
        self.lon = lon
        self.shape = shape
        self.size = len(lat)
        #: the 1-D axes of a regular (lat, lon) / (lon, lat) grid, which locations search by index arithmetic
        self.axes: _zarr_locations.GridAxes | None = None
        self.grid_id = hashlib.md5(identity).hexdigest()  # noqa: S324 (an identifier, not security)
        #: the longitudes normalised once for every field on this grid, freed with it (see `_longitudes.share`)
        self.shared_lon = _longitudes.share(lon)


class _Coord:
    """A decoded 1-D coordinate of a non-spatial dimension."""

    def __init__(self, kind: str, values: pa.Array | None, name: str, size: int) -> None:
        self.kind = kind  # "datetime", "timedelta", "number" or "index"
        self.values = values
        self.name = name
        self.size = size

    def value(self, i: int) -> Any:
        if self.values is None:
            return i
        return self.values[i].as_py()


class _Var:
    """A data variable: an array with spatial dimensions, and the CF roles of its other dimensions."""

    array: _Array
    spatial: tuple[int, ...]
    grid: _Grid
    others: tuple[int, ...]
    coords: dict[int, _Coord]
    time_pos: int | None
    lead_pos: int | None
    member_pos: int | None
    level_pos: int | None
    valid: tuple[tuple[int, ...], tuple[int, ...], pa.Array] | None  # (positions in array dims, their sizes, values)
    scalar_time: datetime.datetime | None
    offset: int = 0
    aliases: frozenset[str]

    @property
    def path(self) -> str:
        return self.array.path

    @property
    def count(self) -> int:
        return math.prod(self.array.shape[p] for p in self.others)

    def ordinal(self, index: Sequence[int]) -> int:
        n = 0
        for p, i in zip(self.others, index):
            n = n * self.array.shape[p] + i
        return self.offset + n


def _aliases(path: str, root: str) -> frozenset[str]:
    names = {path, path.rpartition("/")[2]}
    rel = path[len(root) + 1 :] if root and path.startswith(root + "/") else path
    names.add(rel)
    segments = rel.split("/")
    half = len(segments) // 2
    if len(segments) % 2 == 0 and segments[:half] == segments[half:]:  # HRRR: <level>/<var>/<level>/<var>
        names.add("/".join(segments[:half]))
    return frozenset(names)


# ---------------------------------------------------------------------------------------------------------------------
# fields
# ---------------------------------------------------------------------------------------------------------------------


#: CF ``cell_methods`` over time and the ecCodes ``stepType`` they correspond to
_CELL_METHOD_STEP_TYPES = {"sum": "accum", "mean": "avg", "maximum": "max", "minimum": "min", "point": "instant"}


def _step_type_of_cell_methods(methods: str) -> str | None:
    """The ``stepType`` of CF ``cell_methods`` such as ``"time: sum"`` or ``"area: mean time: maximum"``."""
    match = re.search(r"\btime\s*:\s*(\w+)", methods)
    return _CELL_METHOD_STEP_TYPES.get(match.group(1)) if match else None


class ZarrField:
    """
    One 2-D slice of a variable of a `ZarrReader`: the whole grid at fixed values of the other dimensions.

    It implements the `gribtoarrow.Field` properties (``variable``, ``level``, ``level_type``, ``valid_time``,
    ``reference_time``, ``step``, ``member``, ``units``, ``grid_id``) and `get_data`. Creating one reads no data.
    """

    __slots__ = ("_index", "_prefetched", "_reader", "_var")

    def __init__(self, reader: ZarrReader, var: _Var, index: tuple[int, ...]) -> None:
        self._reader = reader
        self._var = var
        self._index = index
        self._prefetched: pa.Array | None = None  # the values at the locations, read by ZarrReader.extract_points

    # position of the field (over the non-spatial dimensions)

    def _coord_value(self, pos: int | None) -> Any:
        if pos is None:
            return None
        var = self._var
        return var.coords[pos].value(self._index[var.others.index(pos)])

    @property
    def path(self) -> str:
        """The full path of the variable in the store (``2m_above_ground/TMP/2m_above_ground/TMP`` for HRRR)."""
        return self._var.path

    @property
    def field_id(self) -> int:
        """The position of the field among all the fields of the reader (independent of ``where`` / ``sel``)."""
        return self._var.ordinal(self._index)

    @property
    def dims(self) -> dict[str, Any]:
        """The non-spatial dimensions of the field and the coordinate value (index when there is no coordinate)."""
        return {self._var.array.dims[p]: self._coord_value(p) for p in self._var.others}

    @property
    def variable(self) -> str:
        """The name of the array (the last part of its path)."""
        return self._var.array.name

    @property
    def level(self) -> float | None:
        """The value of the level coordinate (the first numeric dimension that is not time, lead or member)."""
        value = self._coord_value(self._var.level_pos)
        return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None

    @property
    def level_type(self) -> str | None:
        """The name of the level coordinate, e.g. ``level`` or ``isobaricInhPa``."""
        pos = self._var.level_pos
        return None if pos is None else self._var.array.dims[pos]

    @property
    def reference_time(self) -> datetime.datetime | None:
        """The initialisation time, for forecasts (a lead time dimension or a separate ``valid_time``); else None."""
        var = self._var
        if var.time_pos is None or (var.lead_pos is None and var.valid is None):
            return None
        return self._coord_value(var.time_pos)

    @property
    def valid_time(self) -> datetime.datetime | None:
        """The time the data are valid for (naive datetime holding UTC); None for data with no time at all."""
        var = self._var
        if var.valid is not None:
            positions, sizes, values = var.valid
            n = 0
            for p, size in zip(positions, sizes):
                n = n * size + self._index[var.others.index(p)]
            return values[n].as_py()
        time = self._coord_value(var.time_pos)
        if time is not None and var.lead_pos is not None:
            lead = self._coord_value(var.lead_pos)
            return None if lead is None else time + lead
        if time is not None:
            return time
        return var.scalar_time

    @property
    def step(self) -> int | None:
        """The lead time in hours (rounded if it is not whole hours); None without a lead time or reference time."""
        lead = self._coord_value(self._var.lead_pos)
        if lead is None:
            reference, valid = self.reference_time, self.valid_time
            if reference is None or valid is None:
                return None
            lead = valid - reference
        hours = lead / datetime.timedelta(hours=1)
        return int(round(hours))

    @property
    def step_type(self) -> str | None:
        """The statistic over the time window: the ``GRIB_stepType`` attribute (as written by cfgrib), else read
        from CF ``cell_methods`` (``time: sum`` is ``accum``, ``mean`` ``avg``, ``maximum`` / ``minimum`` ``max``
        / ``min``, ``point`` ``instant``); None if the array says neither."""
        attrs = self._var.array.attrs
        value = attrs.get("GRIB_stepType")
        if isinstance(value, str) and value:
            return value
        methods = attrs.get("cell_methods")
        if isinstance(methods, str):
            return _step_type_of_cell_methods(methods)
        return None

    @property
    def start_step(self) -> int | None:
        """The start of the time window in hours: the ``GRIB_startStep`` attribute if the array has one, `step`
        for instantaneous fields (or when the statistic is unknown), None for a statistical field whose window
        start is not stored."""
        value = self._var.array.attrs.get("GRIB_startStep")
        if isinstance(value, int) and not isinstance(value, bool):
            return value
        if self.step_type in (None, "instant"):
            return self.step
        return None

    @property
    def member(self) -> int | None:
        value = self._coord_value(self._var.member_pos)
        return int(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None

    @property
    def units(self) -> str | None:
        value = self._var.array.attrs.get("units")
        return value if isinstance(value, str) else None

    @property
    def grid_id(self) -> str:
        """An md5 of the latitude / longitude coordinates: fields with the same id have the same grid."""
        return self._var.grid.grid_id

    @property
    def attrs(self) -> dict[str, Any]:
        """The attributes of the array (as stored)."""
        return dict(self._var.array.attrs)

    def get_data(self, *, names: ColumnNames | None = None, longitudes: Longitudes | None = None, missing: Missing | None = None) -> pa.Table:
        """
        The data of the field.

        Parameters
        ----------
        names : {"legacy", "v1"}, optional
            The column names, see `gribtoarrow.set_column_names`; defaults to that setting. ``"v1"`` gives
            ``latitude``, ``longitude`` and ``value``.
        longitudes : {"normalised", "file", "both"}, optional
            The longitude of the grid point, see `gribtoarrow.set_longitudes` (whose setting is the default): in
            [-180, 180), as the store holds it, or both.

        Returns
        -------
        pyarrow.Table
            Three float64 columns, like `GribMessage.get_data`: ``Latitudes``, ``Longitudes`` and ``Values``, one row
            per grid point in the C order of the spatial dimensions of the variable. Missing values are null.
        """
        grid = self._var.grid
        table = pa.table(
            {colnames.GRID_LATITUDE: grid.lat, colnames.GRID_LONGITUDE: grid.lon, colnames.GRID_VALUE: self._values()}
        )
        return colnames.apply(
            table,
            colnames.resolve(names, self._reader),
            _longitudes.resolve(longitudes, self._reader),
            self._missing_value(missing),
        )

    def _marker(self) -> float | None:
        """The variable's missing value marker: its ``_FillValue`` / ``missing_value`` attribute (as stored: in packed
        units when the variable has ``scale_factor`` / ``add_offset``), None without one."""
        attrs = self._var.array.attrs
        for key in ("_FillValue", "missing_value"):
            value = attrs.get(key)
            if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value):
                return float(value)
        return None

    def _missing_value(self, missing: Missing | None) -> float | None:
        """What the missing points of this field are replaced with in a table (None: they stay null)."""
        return _missing.replacement(_missing.resolve(missing, self._reader), self._marker)

    def _h3_grid(self) -> tuple[pa.Array, pa.Array, tuple[int, int] | None]:
        """The points of the whole grid and its 2-D layout (None unless it is 2-D), for
        `gribtoarrow.h3.suggest_h3_resolution`."""
        grid = self._var.grid
        shape = (grid.shape[0], grid.shape[1]) if len(grid.shape) == 2 else None
        return grid.lat, grid.lon, shape

    def _h3_area_km2(self) -> float:
        """The area of the largest cell of the grid for
        `gribtoarrow.h3.suggest_h3_resolution`."""
        lat, lon, shape = self._h3_grid()
        return _h3.grid_cell_area_km2(lat, lon, shape, largest=True)

    def to_numpy_grid(self) -> _grid.Grid:
        """
        The values on their 2-D grid as numpy arrays (needs numpy: ``pip install gribtoarrow[grid]``).

        Row 0 is the northernmost row and column 0 the westernmost; longitudes are in -180..180 (a global 0..360 grid
        is rolled); missing values are NaN. ``lat`` / ``lon`` are 1-D when the store has 1-D latitude / longitude
        coordinates, else 2-D (curvilinear, or the ``coords=`` of the reader). The other dimensions of the variable
        are those selected by this field. See `gribtoarrow.Grid`.

        Returns
        -------
        gribtoarrow.Grid
            ``crs`` is None: Zarr stores do not carry a PROJ string.

        Raises
        ------
        ValueError
            For a variable on an unstructured / reduced grid (latitude and longitude along one dimension).
        """
        np = _grid.numpy()
        grid = self._var.grid
        if len(grid.shape) != 2:
            raise _grid.unsupported("unstructured", f"({grid.size} points along one dimension)")
        values = self._values().to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
        axes = grid.axes
        if axes is not None:
            lat = axes.lat.to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
            lon = axes.lon.to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
            values = values.reshape(grid.shape)
            if not axes.lat_major:
                values = values.T
            return _grid.Grid(*_grid.regular(values, lat, lon), "regular_ll")
        shape = (grid.shape[0], grid.shape[1])
        lat = grid.lat.to_numpy(zero_copy_only=False).reshape(shape)
        lon = grid.lon.to_numpy(zero_copy_only=False).reshape(shape)
        oriented = _grid.oriented(values.reshape(shape), lat, lon, flip_rows=None, flip_columns=None)
        return _grid.Grid(*oriented, "curvilinear")

    def _field_meta(self) -> _gridio.FieldMeta:
        attrs = self._var.array.attrs

        def text(*keys: str) -> str | None:
            for key in keys:
                value = attrs.get(key)
                if isinstance(value, str) and value:
                    return value
            return None

        grib = {"shortName": self.variable, "paramId": attrs.get("GRIB_paramId")}
        return _gridio.FieldMeta(
            name=self.variable,
            units=self.units,
            long_name=text("long_name", "GRIB_name"),
            standard_name=text("standard_name", "GRIB_cfName"),
            grib=grib,
            level_type=self.level_type,
            level=self.level,
            reference_time=self.reference_time,
            valid_time=self.valid_time,
        )

    def to_xarray(self) -> Any:
        """
        The field as a CF-style `xarray.DataArray` (needs xarray: ``pip install gribtoarrow[xarray]``).

        Built from `to_numpy_grid`: dims ``("latitude", "longitude")`` with 1-D coordinates when the store has them,
        else ``("y", "x")`` with 2-D coordinates. Scalar coordinates ``time``, ``step``, ``valid_time`` (when the
        field has them) and the level (named after the level coordinate). ``name`` is the variable name; attrs have
        ``units``, ``long_name`` and ``standard_name`` (from the array attributes), ``GRIB_shortName`` and
        ``GRIB_gridType``.
        """
        return _gridio.to_xarray(self.to_numpy_grid(), self._field_meta())

    def to_geotiff(
        self, path: str | os.PathLike[str], *, cog: bool = False, compress: str = "deflate", nodata: float = math.nan
    ) -> None:
        """
        Writes the field as a float32 single band GeoTIFF (needs rasterio: ``pip install gribtoarrow[geotiff]``).

        Only fields on a regular grid (1-D, evenly spaced latitude / longitude, EPSG:4326) are supported, else
        ``NotImplementedError``. See `GribMessage.to_geotiff` for the parameters.
        """
        _gridio.to_geotiff(
            self.to_numpy_grid(), self._field_meta(), path, cog=cog, compress=compress, nodata=nodata
        )

    def _values(self) -> pa.Array:
        """The decoded values of the whole grid (float64, nulls for missing), flat in the order of the grid."""
        var = self._var
        array = var.array
        fixed = dict(zip(var.others, self._index))
        raw = self._reader._source.plane(array, fixed, var.spatial)
        values = array.finish(raw)
        grid = var.grid
        if len(values) != grid.size:
            raise ValueError(
                f"The grid of {array.path!r} has {grid.size} points but its data {len(values)}: "
                "the coordinates do not match the variable"
            )
        return values

    def _request(self, indexes: pa.Array) -> PartialRequest:
        var = self._var
        grid = var.grid
        array = var.array
        if math.prod(array.shape[p] for p in var.spatial) != grid.size:
            raise ValueError(
                f"The grid of {array.path!r} has {grid.size} points but its data "
                f"{math.prod(array.shape[p] for p in var.spatial)}: the coordinates do not match the variable"
            )
        return PartialRequest(array, dict(zip(var.others, self._index)), var.spatial, indexes)

    def _gather(self, indexes: pa.Array) -> pa.Array:
        """The values at the flat grid positions ``indexes`` (int64), null where missing.

        Only the blocks (blosc) or inner chunks (v3 sharding) holding the points are read, see `_zarr_partial`; the
        values are those of reading the whole chunks. `ZarrReader.extract_points` reads the points of many fields at
        once and leaves them in ``_prefetched``.
        """
        if len(indexes) == 0:
            return pa.array([], pa.float64())
        if self._prefetched is not None:
            return self._prefetched
        raw = self._reader._source.gather([self._request(indexes)])[0]
        return self._var.array.finish(raw)

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        """Arrow PyCapsule protocol: the same data as `get_data`, with the column names of
        `gribtoarrow.set_column_names` and the longitudes of `gribtoarrow.set_longitudes` (there is no per-call argument on
        a protocol method)."""
        return self.get_data().__arrow_c_stream__(requested_schema)

    def get_data_with_locations(
        self, *, names: ColumnNames | None = None, longitudes: Longitudes | None = None, missing: Missing | None = None
    ) -> pa.Table:
        """
        The values at the locations given to `ZarrReader.with_locations` which are inside the grid.

        Returns
        -------
        pyarrow.Table
            The same columns as `GribMessage.get_data_with_locations`: the pass through columns of the locations
            (``surrogate_key``, ``lat``, ``lon`` and any others), then ``parameterId`` (int32, null: Zarr has none),
            ``modelNo`` (uint8, null), ``forecast_date`` (the reference time, else the valid time), ``datetime`` (the
            valid time), ``distance`` (km to the nearest grid point), ``nearestlatitude``, ``nearestlongitude``
            and ``value`` (null where missing). One row per location inside the grid, in the order of the locations,
            including locations that share a grid point. With ``names="v1"`` ``nearestlatitude`` /
            ``nearestlongitude`` are called ``latitude`` / ``longitude``; a pass through column with one of those names
            raises ``ValueError``. ``longitudes`` as in `get_data` (``"both"`` adds ``nearestfilelongitude``).
        """
        return colnames.apply(
            self._data_with_locations(),
            colnames.resolve(names, self._reader),
            _longitudes.resolve(longitudes, self._reader),
            self._missing_value(missing),
        )

    def _data_with_locations(self) -> pa.Table:
        reader = self._reader
        located = reader._located(self._var)
        table = data_with_locations(located, self._gather, self._head(), reader._location_options)
        return reader._finish_located(table, self)

    def _head(self) -> Head:
        """The values of parameterId, modelNo, forecast_date and datetime of the result columns."""
        valid = self.valid_time
        reference = self.reference_time or valid
        return (None, None, reference, valid)

    def get_data_in_shapes(self, *, names: ColumnNames | None = None, longitudes: Longitudes | None = None, missing: Missing | None = None) -> pa.Table:
        """
        The values at the grid points inside the shapes given to `ZarrReader.with_shapes`.

        Returns
        -------
        pyarrow.Table
            The same columns as `GribMessage.get_data_in_shapes`: ``shape_id``, ``shape``, ``fraction`` (only with
            ``cells="fraction"``), the requested properties, ``parameterId`` (null: Zarr has none), ``modelNo`` (null),
            ``forecast_date``, ``datetime``, ``latitude``, ``longitude`` (the grid point) and ``value`` (null where
            missing). One row per (shape, grid point), by shape and then C order of the spatial dimensions. Only the
            chunks, blocks or inner chunks holding those points are read. These names are also those of
            ``names="v1"`` (the argument is accepted for consistency). ``longitudes`` as in `get_data` (``"both"``
            adds ``file_longitude``).
        """
        return colnames.apply(
            self._data_in_shapes(),
            colnames.resolve(names, self._reader),
            _longitudes.resolve(longitudes, self._reader),
            self._missing_value(missing),
        )

    def _data_in_shapes(self) -> pa.Table:
        if self._reader._shapes is None:
            raise ArrowGenericException("No shapes have been set on the reader: use with_shapes")
        return data_in_shapes(self._reader._located(self._var), self._gather, self._head())

    def __repr__(self) -> str:
        return f"<ZarrField {self._var.path} {self.dims}>"


# ---------------------------------------------------------------------------------------------------------------------
# the reader
# ---------------------------------------------------------------------------------------------------------------------


def _flatten_coords(values: Any, what: str) -> pa.Array:
    if isinstance(values, pa.ChunkedArray):
        values = _flat(values)
    if not isinstance(values, pa.Array):
        values = pa.array(values)
    while pa.types.is_list(values.type) or pa.types.is_large_list(values.type):
        values = values.flatten()
    try:
        return values.cast(pa.float64())
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError) as e:
        raise ValueError(f"coords[{what!r}] must be numbers: {e}") from None


def _normalise_coords(coords: Any) -> tuple[pa.Array, pa.Array]:
    """``(latitude, longitude)`` flat float64 arrays from a mapping / table with latitude and longitude columns."""
    if isinstance(coords, Mapping):
        columns: dict[str, Any] = dict(coords)
    else:
        table = _to_table(coords)
        columns = {name: table.column(name) for name in table.column_names}
    lowered = {str(k).lower(): v for k, v in columns.items()}

    def pick(names: tuple[str, ...]) -> Any:
        for n in names:
            if n in lowered:
                return lowered[n]
        raise ValueError(f"coords needs a {names[0]!r} entry (or one of {', '.join(names[1:])}), got {sorted(columns)}")

    lat = _flatten_coords(pick(("latitude", "lat", "latitudes")), "latitude")
    lon = _flatten_coords(pick(("longitude", "lon", "longitudes")), "longitude")
    _coords._check_latitude(lat, "raise", "coords 'latitude'")
    return lat, lon


def _wanted_mask(coord: _Coord, wanted: Any) -> pa.Array:
    """A boolean mask over the coordinate: the values matched by a ``sel`` condition (scalar, list or inclusive slice)."""
    values = coord.values
    if values is None:
        values = _arange(coord.size)

    def convert(x: Any) -> pa.Scalar:
        if coord.kind == "datetime":
            if isinstance(x, str):
                x = datetime.datetime.fromisoformat(x)
            elif isinstance(x, datetime.date) and not isinstance(x, datetime.datetime):
                x = datetime.datetime(x.year, x.month, x.day)
            if isinstance(x, datetime.datetime) and x.tzinfo is not None:
                x = x.astimezone(datetime.timezone.utc).replace(tzinfo=None)
        return pa.scalar(x, values.type)

    if isinstance(wanted, slice):
        if wanted.step is not None:
            raise ValueError("sel() slices do not support a step")
        mask = pa.repeat(pa.scalar(True), len(values))
        if wanted.start is not None:
            mask = pc.and_(mask, pc.greater_equal(values, convert(wanted.start)))
        if wanted.stop is not None:
            mask = pc.and_(mask, pc.less_equal(values, convert(wanted.stop)))  # inclusive, like xarray's label slices
        return mask
    if isinstance(wanted, (list, tuple, set, frozenset)):
        return pc.is_in(values, value_set=pa.array([convert(x).as_py() for x in wanted], values.type))
    return pc.equal(values, convert(wanted))


class ZarrReader(_BaseReader[ZarrField]):
    """
    Reads a CF style Zarr store (v2 or v3, including sharded arrays) as `ZarrField` objects.

    The interface is the one of `GribReader` (iteration, ``where``, ``map``, ``to_table``, ``to_parquet``); see the
    module documentation for the output conventions.

    Parameters
    ----------
    source : str, os.PathLike or Store
        A local directory, an ``http(s)://`` / ``gs://`` / ``s3://`` URL, or a `gribtoarrow._stores.Store`.
    variables : str or sequence of str, optional
        Only these data variables, by array path or name (for nested groups also ``<level>/<variable>``).
    group : str, optional
        Only the arrays below this group of the store.
    storage_options : dict, optional
        For ``fsspec`` stores that need credentials (``open_store``).
    coords : mapping or table, optional
        ``latitude`` and ``longitude`` of the grid for projected variables that have no latitude / longitude
        coordinates (NOAA HRRR): flat arrays of ``ny * nx`` values, or 2-D nested lists, in the C order of the
        variable's ``(y, x)`` dimensions. They also replace a latitude coordinate that is not a latitude in degrees
        north (units radians, a colatitude, a rotated pole ``grid_latitude``, or values beyond +-90), which is
        otherwise a ValueError. Their latitudes must be in [-90, 90].
    cache_bytes : int
        The size of the cache of decoded chunks (default 512 MiB).
    max_workers : int
        The number of threads fetching and decoding the chunks of one field.
    partial_threshold : float
        Reading the values at locations (`with_locations`, `extract_points`) fetches only the blosc blocks holding the
        points when they are at most this fraction of the blocks of the chunk, else the whole chunk. 0 never reads
        partially, 1 always does (where the codecs allow it). Sharded arrays read only the inner chunks needed in any
        case. Default 0.5.
    longitudes : {"normalised", "file", "both"}, optional
        The longitudes of everything this reader and its fields produce, unless a call says otherwise; by default the
        ``with gribtoarrow.settings(...)`` / `gribtoarrow.set_defaults` / environment value.
    names : {"legacy", "v1"}, optional
        The column names, as ``longitudes``.
    missing : {"null", "file"} or float, optional
        What a point missing under a GRIB bitmap holds in the tables of this reader (see `gribtoarrow.get_defaults`
        for the default): null, the field's own marker (``"file"``) or a number, as ``longitudes``.

    Notes
    -----
    The spatial dimensions of a variable are found from its coordinates: 1-D ``latitude`` / ``longitude``
    dimension coordinates in any order, 2-D ``latitude`` / ``longitude`` arrays (curvilinear grids), or 1-D
    ones along one dimension (unstructured grids). Time coordinates need ``"<unit> since <date>"`` units with the
    ``standard``, ``gregorian`` or ``proleptic_gregorian`` calendar; lead times are numbers with time units.
    Zarr ``datetime64`` / ``timedelta64`` dtypes are not supported.

    Examples
    --------
    >>> import datetime
    >>> reader = ZarrReader("era5.zarr", variables="2m_temperature")  # doctest: +SKIP
    >>> window = slice(datetime.datetime(2020, 1, 1), datetime.datetime(2020, 1, 2))  # doctest: +SKIP
    >>> table = reader.where(valid_time=window).extract_points("points.csv")  # doctest: +SKIP
    """

    def __init__(
        self,
        source: str | os.PathLike[str] | Store,
        *,
        variables: str | Sequence[str] | None = None,
        group: str | None = None,
        storage_options: dict[str, Any] | None = None,
        coords: TableLike | None = None,
        cache_bytes: int = _DEFAULT_CACHE_BYTES,
        max_workers: int = 16,
        partial_threshold: float = DEFAULT_PARTIAL_THRESHOLD,
        longitudes: Longitudes | None = None,
        names: ColumnNames | None = None,
        missing: Missing | None = None,
        variable_names: VariableNames | None = None,
    ) -> None:
        if not 0.0 <= partial_threshold <= 1.0:
            raise ValueError("partial_threshold must be between 0 and 1")
        self._init_state(longitudes, names, missing, variable_names)
        if isinstance(source, (str, os.PathLike)):
            self.store: Store = open_store(source, storage_options)
            if hasattr(self.store, "max_workers"):
                self.store.max_workers = max_workers  # ty: ignore[invalid-assignment]
        else:
            self.store = source
        self._source = _Source(self.store, cache_bytes, max_workers, partial_threshold)
        self._group = (group or "").strip("/")
        self._user_coords = _normalise_coords(coords) if coords is not None else None
        self._dim_filters: dict[str, Any] = {}
        self._iterator: Iterator[ZarrField] | None = None
        self._coord_cache: dict[str, pa.Array] = {}
        self._decoded: dict[str, _Coord] = {}
        self._pushed: list[dict[_Var, bool | list[Constraint] | None]] = []
        self._views = SortedViews()
        self._coord_lock = threading.RLock()
        self._grids: dict[Any, _Grid] = {}
        self._location_lock = threading.RLock()
        self._location_lat: pa.Array | None = None
        self._location_lon: pa.Array | None = None
        self._located_cache: dict[tuple[str, float], Located] = {}
        self.location_builds = 0

        zarr_format, entries = _load_metadata(self.store)
        self.zarr_format = zarr_format
        self._arrays = {path: _Array(path, meta, attrs, zarr_format) for path, (meta, attrs) in sorted(entries.items())}
        self._by_group: dict[str, dict[str, _Array]] = {}
        for array in self._arrays.values():
            self._by_group.setdefault(array.group, {})[array.name] = array
        self._coordinate_paths = self._find_coordinate_paths()

        wanted = [variables] if isinstance(variables, str) else list(variables) if variables is not None else None
        candidates = [
            a for a in self._arrays.values() if not self._group or a.group == self._group or a.group.startswith(self._group + "/")
        ]
        self._vars: list[_Var] = []
        matched: set[str] = set()
        for array in candidates:
            if wanted is not None:
                aliases = _aliases(array.path, self._group)
                hit = [w for w in wanted if w in aliases]
                if not hit:
                    continue
                matched.update(hit)
            var = self._analyse(array)
            if var is not None:
                self._vars.append(var)
        if wanted is not None:
            absent = [w for w in wanted if w not in matched]
            if absent:
                raise KeyError(
                    f"Variables not found in the store: {absent}. Available: {[v.array.path for v in self._all_fields()]}"
                )
            not_fields = [w for w in matched if not any(w in v.aliases for v in self._vars)]
            if not_fields:
                raise ValueError(f"{not_fields} are arrays but not data variables (no latitude / longitude dimensions)")
        offset = 0
        for var in self._vars:
            var.offset = offset
            offset += var.count
        self._level_is_int = all(
            all(isinstance(v, int) or (isinstance(v, float) and v == int(v)) for v in self._level_values(var))
            for var in self._vars
        )

    # ---- structure -------------------------------------------------------------------------------------------------

    def _all_fields(self) -> list[_Var]:
        out = []
        for array in self._arrays.values():
            try:
                var = self._analyse(array)
            except (ValueError, NotImplementedError):
                continue
            if var is not None:
                out.append(var)
        return out

    @property
    def variables(self) -> list[str]:
        """The paths of the data variables of this reader."""
        return [v.array.path for v in self._vars]

    def _scope(self, group: str) -> list[dict[str, _Array]]:
        """The arrays of ``group`` and of its parents, nearest first."""
        out = []
        parts = group.split("/") if group else []
        for n in range(len(parts), -1, -1):
            out.append(self._by_group.get("/".join(parts[:n]), {}))
        return out

    def _lookup(self, group: str, name: str) -> _Array | None:
        for arrays in self._scope(group):
            found = arrays.get(name)
            if found is not None:
                return found
        return None

    def _referenced(self, array: _Array) -> list[_Array]:
        """The arrays named by the ``coordinates`` / ``grid_mapping`` / ``bounds`` attributes."""
        names: list[str] = []
        for key in ("coordinates", "grid_mapping", "bounds", "climatology", "cell_measures", "ancillary_variables"):
            value = array.attrs.get(key)
            if isinstance(value, str):
                names += [n for n in re.split(r"[\s:]+", value) if n]
        found = [self._lookup(array.group, n) for n in names]
        return [f for f in found if f is not None]

    def _find_coordinate_paths(self) -> set[str]:
        """Arrays that are coordinates, not data: dimension coordinates, lat / lon, and those named by attributes."""
        paths: set[str] = set()
        for array in self._arrays.values():
            if array.shape and len(array.shape) == 1 and array.dims[0] == array.name:
                paths.add(array.path)
            if _is_lat(array) or _is_lon(array) or array.name.lower() in _TIME_NAMES:
                paths.add(array.path)
            paths.update(a.path for a in self._referenced(array))
        return paths

    def _read(self, array: _Array) -> pa.Array:
        with self._coord_lock:
            found = self._coord_cache.get(array.path)
            if found is None:
                array.require()
                found = self._coord_cache[array.path] = self._source.read_all(array)
            return found

    def _decode_coord(self, array: _Array, dim: str, size: int) -> _Coord:
        """The decoded coordinate (CF times vectorised with pyarrow), computed once per array."""
        with self._coord_lock:
            found = self._decoded.get(array.path)
            if found is None or found.size != size:
                found = self._decoded[array.path] = self._decode_coord_uncached(array, size)
            return found

    def _decode_coord_uncached(self, array: _Array, size: int) -> _Coord:
        values = self._read(array)
        since = _since_units(array.attrs)
        if since is not None:
            return _Coord("datetime", _decode_datetimes(values, *since), array.name, size)
        lead = _lead_units(array.attrs)
        if lead is not None:
            return _Coord("timedelta", _decode_timedeltas(values, lead), array.name, size)
        return _Coord("number", values, array.name, size)

    def _build_grid(self, key: Any, lat: pa.Array, lon: pa.Array, shape: tuple[int, ...], identity: bytes) -> _Grid:
        with self._coord_lock:
            grid = self._grids.get(key)
            if grid is None:
                grid = self._grids[key] = _Grid(lat, lon, shape, identity)
            return grid

    def _spatial(self, array: _Array) -> tuple[tuple[int, ...], _Grid] | None:
        """The positions of the spatial dimensions of ``array`` and their grid, None if it has no spatial dimensions."""
        dims, group = array.dims, array.group
        scope = [a for arrays in self._scope(group) for a in arrays.values()] + self._referenced(array)

        # 1-D latitude and longitude dimension coordinates (any order)
        dimension_coords: dict[int, _Array] = {}
        for pos, d in enumerate(dims):
            c = self._lookup(group, d)
            if c is not None and c.shape and len(c.shape) == 1 and c.dims[0] == d:
                dimension_coords[pos] = c
        lat_pos = next((p for p, c in dimension_coords.items() if _is_lat(c)), None)
        lon_pos = next((p for p, c in dimension_coords.items() if _is_lon(c)), None)
        if lat_pos is not None and lon_pos is not None:
            order = sorted((lat_pos, lon_pos))
            la, lo = dimension_coords[lat_pos], dimension_coords[lon_pos]
            lat1, lon1 = self._read(la), self._read(lo)
            n0, n1 = (len(lat1), len(lon1)) if lat_pos < lon_pos else (len(lon1), len(lat1))
            problem = _latitude_problem(la, lat1.cast(pa.float64()))
            if problem is not None:
                return tuple(order), self._user_grid(array, la, problem, (n0, n1))
            key = ("regular", la.path, lo.path, lat_pos < lon_pos)
            with self._coord_lock:
                known = self._grids.get(key)
            if known is not None:
                return tuple(order), known
            k = _arange(n0 * n1)
            outer, inner = pc.divide(k, n1), pc.subtract(k, pc.multiply(pc.divide(k, n1), n1))
            if lat_pos < lon_pos:
                lat_flat, lon_flat = lat1.take(outer), lon1.take(inner)
            else:
                lon_flat, lat_flat = lon1.take(outer), lat1.take(inner)
            identity = b"regular|" + str(lat_pos < lon_pos).encode() + _buffer_bytes(lat1) + b"|" + _buffer_bytes(lon1)
            grid = self._build_grid(key, lat_flat.cast(pa.float64()), lon_flat.cast(pa.float64()), (n0, n1), identity)
            if grid.axes is None:
                grid.axes = _zarr_locations.GridAxes(lat1.cast(pa.float64()), lon1.cast(pa.float64()), lat_pos < lon_pos)
            return tuple(order), grid

        # 2-D latitude / longitude (curvilinear)
        lats2 = [a for a in scope if _is_lat(a) and len(a.shape) == 2 and set(a.dims) <= set(dims)]
        lons2 = [a for a in scope if _is_lon(a) and len(a.shape) == 2 and set(a.dims) <= set(dims)]
        for la in lats2:
            lo = next((c for c in lons2 if c.dims == la.dims), None)
            if lo is None:
                continue
            order = tuple(dims.index(d) for d in la.dims)
            if list(order) != sorted(order):
                raise NotImplementedError(
                    f"{array.path!r}: the dimensions of {la.path!r} {la.dims} are in another order than the variable's {dims}"
                )
            key = ("curvilinear", la.path, lo.path)
            with self._coord_lock:
                known = self._grids.get(key)
            if known is not None:
                return order, known
            lat_f, lon_f = self._read(la).cast(pa.float64()), self._read(lo).cast(pa.float64())
            problem = _latitude_problem(la, lat_f)
            if problem is not None:
                return order, self._user_grid(array, la, problem, tuple(la.shape))
            identity = b"curvilinear|" + _buffer_bytes(lat_f) + b"|" + _buffer_bytes(lon_f)
            return order, self._build_grid(key, lat_f, lon_f, tuple(la.shape), identity)

        # 1-D latitude and longitude along one dimension (a reduced / unstructured grid)
        lats1 = [a for a in scope if _is_lat(a) and len(a.shape) == 1 and a.dims[0] in dims]
        for la in lats1:
            lo = next((c for c in scope if _is_lon(c) and len(c.shape) == 1 and c.dims == la.dims), None)
            if lo is None:
                continue
            key = ("unstructured", la.path, lo.path)
            lat_f, lon_f = self._read(la).cast(pa.float64()), self._read(lo).cast(pa.float64())
            problem = _latitude_problem(la, lat_f)
            if problem is not None:
                return (dims.index(la.dims[0]),), self._user_grid(array, la, problem, tuple(la.shape))
            identity = b"unstructured|" + _buffer_bytes(lat_f) + b"|" + _buffer_bytes(lon_f)
            return (dims.index(la.dims[0]),), self._build_grid(key, lat_f, lon_f, tuple(la.shape), identity)

        # projected x / y without latitude / longitude: the user has to supply them
        if len(dims) >= 2 and all(_is_projected(d, self._lookup(group, d)) for d in dims[-2:]):
            positions = (len(dims) - 2, len(dims) - 1)
            shape = (array.shape[-2], array.shape[-1])
            if self._user_coords is None:
                raise ValueError(
                    f"{array.path!r} is on a projected grid (dimensions {dims[-2:]}) and the store has no latitude / "
                    "longitude coordinates for it (NOAA HRRR stores keep them outside the Zarr). Pass them as "
                    "ZarrReader(..., coords={'latitude': ..., 'longitude': ...}): flat arrays of "
                    f"{shape[0] * shape[1]} values (or {shape[0]} x {shape[1]} nested lists) in the C order of {tuple(dims[-2:])}."
                )
            lat, lon = self._user_coords
            if len(lat) != shape[0] * shape[1] or len(lon) != len(lat):
                raise ValueError(
                    f"coords has {len(lat)} latitudes and {len(lon)} longitudes but {array.path!r} has "
                    f"{shape[0]} x {shape[1]} = {shape[0] * shape[1]} grid points"
                )
            identity = b"user|" + _buffer_bytes(lat) + b"|" + _buffer_bytes(lon)
            return positions, self._build_grid(("user", shape), lat, lon, shape, identity)
        return None

    def _user_grid(self, array: _Array, latitude: _Array, problem: str, shape: tuple[int, ...]) -> _Grid:
        """The grid of ``coords=`` in place of the latitude coordinate ``latitude``, which is not usable (``problem``)."""
        n = math.prod(shape)
        if self._user_coords is None:
            raise ValueError(
                f"The latitude coordinate {latitude.path!r} of {array.path!r} is not a latitude in degrees north: "
                f"{problem}. Pass the true coordinates as ZarrReader(..., coords={{'latitude': ..., 'longitude': ...}}): "
                f"flat arrays of {n} values in the C order of the grid's dimensions {tuple(latitude.dims)}."
            )
        lat, lon = self._user_coords
        if len(lat) != n or len(lon) != len(lat):
            raise ValueError(
                f"coords has {len(lat)} latitudes and {len(lon)} longitudes but {array.path!r} has {n} grid points "
                f"(its latitude coordinate {latitude.path!r} is not usable: {problem})"
            )
        identity = b"user|" + _buffer_bytes(lat) + b"|" + _buffer_bytes(lon)
        return self._build_grid(("user", shape), lat, lon, shape, identity)

    def _analyse(self, array: _Array) -> _Var | None:
        """The `_Var` of an array if it is a data variable (it has spatial dimensions), else None."""
        if not array.shape or not array.is_numeric or array.path in self._coordinate_paths:
            return None
        found = self._spatial(array)
        if found is None:
            return None
        spatial, grid = found
        if len(spatial) > 2:  # pragma: no cover - the detection above gives at most two
            return None
        var = _Var()
        var.array = array
        var.spatial = spatial
        var.grid = grid
        var.others = tuple(p for p in range(len(array.shape)) if p not in spatial)
        var.aliases = _aliases(array.path, self._group)
        var.coords = {}
        for p in var.others:
            d = array.dims[p]
            c = self._lookup(array.group, d)
            if c is not None and len(c.shape) == 1 and c.dims[0] == d and c.is_numeric:
                var.coords[p] = self._decode_coord(c, d, array.shape[p])
            else:
                var.coords[p] = _Coord("index", None, d, array.shape[p])

        def first(kind: str) -> int | None:
            return next((p for p in var.others if var.coords[p].kind == kind), None)

        var.time_pos = first("datetime")
        var.lead_pos = first("timedelta")
        var.member_pos = next(
            (p for p in var.others if array.dims[p].lower() in _MEMBER_NAMES),
            None,
        )
        var.level_pos = next(
            (
                p
                for p in var.others
                if var.coords[p].kind == "number" and p != var.member_pos and array.dims[p].lower() not in _TIME_NAMES
            ),
            None,
        )

        # a 2-D (or 1-D) valid_time coordinate over the non-spatial dimensions, or a scalar time
        var.valid = None
        var.scalar_time = None
        other_dims = [array.dims[p] for p in var.others]
        valid_array = self._lookup(array.group, "valid_time")
        if (
            valid_array is not None
            and valid_array.is_numeric
            and valid_array.shape
            and set(valid_array.dims) <= set(other_dims)
            and _since_units(valid_array.attrs) is not None
            and not (len(valid_array.dims) == 1 and valid_array.dims[0] == "valid_time")
        ):
            since = _since_units(valid_array.attrs)
            assert since is not None
            positions = tuple(array.dims.index(d) for d in valid_array.dims)
            var.valid = (
                positions,
                tuple(valid_array.shape),
                _decode_datetimes(self._read(valid_array), *since),
            )
        for name in ("time", "valid_time"):
            scalar = self._lookup(array.group, name)
            if scalar is not None and scalar.is_numeric and scalar.shape == () and var.valid is None:
                since = _since_units(scalar.attrs)
                if since is not None and var.time_pos is None:
                    value = _decode_datetimes(self._read(scalar), *since)[0].as_py()
                    var.scalar_time = value
                    break
        return var

    def _level_values(self, var: _Var) -> list[Any]:
        pos = var.level_pos
        if pos is None:
            return []
        coord = var.coords[pos]
        return [] if coord.values is None else [v for v in coord.values.to_pylist() if v is not None]

    # ---- selection -------------------------------------------------------------------------------------------------

    def sel(self, **selection: Any) -> ZarrReader:
        """
        Restricts the reader by the *coordinate values of dimensions* (like ``xarray.Dataset.sel``), before reading.

        Parameters
        ----------
        **selection
            ``<dimension name>=value``: a scalar, a list of values, or ``slice(start, stop)`` (both ends included,
            as in xarray). Values are compared with the decoded coordinate: ``datetime.datetime`` (or ISO string)
            for time dimensions, ``datetime.timedelta`` for lead times, numbers otherwise. Variables which do not
            have the dimension are left alone.

        Returns
        -------
        ZarrReader
            This reader, so calls can be chained. Like `where` it configures the reader: call it before iterating.

        Raises
        ------
        ValueError
            If no variable has a dimension of that name.
        """
        known = {var.array.dims[p] for var in self._vars for p in var.others}
        for dim in selection:
            if dim not in known:
                raise ValueError(f"No variable has a non-spatial dimension {dim!r}; available: {sorted(known)}")
        self._dim_filters.update(selection)
        return self

    #: set to False to filter every field with its Python predicate instead of pushing `where` to the coordinates
    _pushdown = True

    def where(self, **selection: Any) -> ZarrReader:
        """
        Restricts the reader to the fields matching every given condition, **before their values are decoded**.

        The conditions are those of `GribReader.where`. Those on ``variable``, ``valid_time``, ``reference_time``,
        ``step``, ``level``, ``level_type`` and ``member`` are applied to the coordinates (binary search of a sorted
        coordinate, else a vectorised mask), so only the indexes which pass are enumerated, whatever the size of the
        store: ``where(valid_time=slice(a, b), level=500)`` on 1.3 million hours x 37 levels walks a few fields. Other
        keys are tested per field. ``sel`` and ``where`` can be combined; all the conditions must hold.
        """
        for name, wanted in selection.items():
            predicate = _predicate(self, name, wanted)
            if not self._pushdown or name not in PUSHABLE:
                self._predicates.append(predicate)
                continue
            plan = {var: push(var, name, wanted, self._views) for var in self._vars}
            self._pushed.append(plan)
            unhandled = {var for var, found in plan.items() if found is None}
            if unhandled:  # the variables for which the condition cannot be pushed down keep the per field test
                self._predicates.append(lambda field, p=predicate, u=unhandled: field._var not in u or p(field))
        return self

    def _constraints(self, var: _Var) -> list[Constraint] | None:
        """The constraints of ``where`` and ``sel`` on a variable, or None if no field of it can pass."""
        found: list[Constraint] = []
        for plan in self._pushed:
            verdict = plan.get(var)
            if verdict is False:
                return None
            if isinstance(verdict, list):
                found.extend(verdict)
        for p in var.others:
            wanted = self._dim_filters.get(var.array.dims[p], _ALL)
            if wanted is not _ALL:
                found.append(Constraint((p,), 0, var.array.shape[p], _wanted_mask(var.coords[p], wanted)))
        return found

    def _groups(self, var: _Var) -> list[tuple[list[int], Sequence[int]]] | None:
        """``[(sizes of the dimensions of a group, allowed flat indexes)]`` of a variable; None if no field passes."""
        constraints = self._constraints(var)
        if constraints is None:
            return None
        others = var.others
        shape = [var.array.shape[p] for p in others]
        # dimensions tied together by a constraint over several of them form one group
        spans = sorted(
            (others.index(c.positions[0]), others.index(c.positions[-1])) for c in constraints if len(c.positions) > 1
        )
        runs: list[list[int]] = []
        i = 0
        while i < len(others):
            end = i
            for first, last in spans:
                if first <= end:
                    end = max(end, last)
            runs.append(list(range(i, end + 1)))
            i = end + 1
        out: list[tuple[list[int], Sequence[int]]] = []
        for run in runs:
            sizes = [shape[i] for i in run]
            total = math.prod(sizes)
            lo, hi = 0, total
            masks: list[pa.Array] = []
            for c in constraints:
                inside = [others.index(p) for p in c.positions]
                if inside[0] not in run:
                    continue
                if len(inside) == len(run):
                    lo, hi = max(lo, c.lo), min(hi, c.hi)
                    if c.mask is not None:
                        masks.append(c.mask)
                    continue
                size = math.prod(shape[i] for i in inside)  # a part of the group: spread over the whole of it
                base = c.mask if c.mask is not None else pa.repeat(pa.scalar(True), size)
                axis = _arange(size)
                base = pc.and_(base, pc.and_(pc.greater_equal(axis, c.lo), pc.less(axis, c.hi)))
                inner = math.prod(shape[i] for i in run if i > inside[-1])
                q = pc.divide(_arange(total), inner)
                masks.append(pc.take(base, pc.subtract(q, pc.multiply(pc.divide(q, size), size))))
            if hi <= lo:
                return None
            allowed: Sequence[int] = range(lo, hi)
            if masks:
                mask = masks[0]
                for other in masks[1:]:
                    mask = pc.and_(mask, other)
                found = pc.indices_nonzero(mask.slice(lo, hi - lo)).cast(pa.int64())
                allowed = pc.add(found, lo).to_pylist()
                if not allowed:
                    return None
            out.append((sizes, allowed))
        return out

    def _enumerate(self) -> Iterator[ZarrField]:
        for var in self._vars:
            groups = self._groups(var)
            if groups is None:
                continue
            if not groups:
                yield ZarrField(self, var, ())
                continue
            yield from self._walk(var, groups, 0, ())

    def _walk(
        self, var: _Var, groups: list[tuple[list[int], Sequence[int]]], k: int, prefix: tuple[int, ...]
    ) -> Iterator[ZarrField]:
        sizes, allowed = groups[k]
        last = k == len(groups) - 1
        for flat in allowed:
            if len(sizes) == 1:
                part: tuple[int, ...] = (flat,)
            else:
                digits = []
                for size in reversed(sizes):
                    flat, digit = divmod(flat, size)
                    digits.append(digit)
                part = tuple(reversed(digits))
            if last:
                yield ZarrField(self, var, prefix + part)
            else:
                yield from self._walk(var, groups, k + 1, prefix + part)

    # ---- hooks of _BaseReader --------------------------------------------------------------------------------------

    def _start_iteration(self) -> None:
        self._iterator = self._enumerate()

    def _next_field(self) -> ZarrField:
        if self._iterator is None:
            self._start_iteration()
        assert self._iterator is not None
        return next(self._iterator)

    def _field_id(self, field: ZarrField) -> int:
        return field.field_id

    def _export_grid(self, field: ZarrField) -> dict[str, Any] | None:
        var = field._var
        grid = var.grid
        ni = nj = None
        if len(grid.shape) == 2 and (grid.axes is None or grid.axes.lat_major):
            nj, ni = grid.shape  # C order of the spatial dimensions: the last one varies fastest
        return {"gridType": "zarr", "Ni": ni, "Nj": nj, "radius_km": self._radius_km(var)}

    def _export_message(self, field: ZarrField) -> dict[str, Any]:
        # as ZarrField._head: the reference time, else the valid time; Zarr has no member number
        return {"forecast_date": field.reference_time or field.valid_time, "modelNo": None}

    def _format_field_table(self, field: ZarrField, with_locations: bool, missing: Missing = "null") -> pa.Table:
        if not with_locations:
            data = field.get_data(names="legacy", longitudes="file", missing=missing)
        elif self._shapes is not None:
            data = field.get_data_in_shapes(names="legacy", longitudes="file", missing=missing)
        else:
            data = field.get_data_with_locations(names="legacy", longitudes="file", missing=missing)
        n = data.num_rows
        level = field.level
        valid = field.valid_time
        step = field.step
        identity: dict[str, pa.Array] = {
            "message_id": repeat(field.field_id, pa.int64(), n),
            "shortName": repeat_string(field.variable, n),
            "parameterId": repeat(None, pa.int32(), n),
            "step": repeat(step, pa.int64(), n),
            "startStep": repeat(field.start_step, pa.int64(), n),
            "level": repeat(None if level is None else (int(level) if self._level_is_int else level), self._level_type(), n),
            "typeOfLevel": repeat_string(field.level_type or "", n),
            "datetime": repeat(valid, pa.timestamp("us"), n),
        }
        return _prepend_identity(data, identity)

    def _level_type(self) -> pa.DataType:
        return pa.int64() if self._level_is_int else pa.float64()

    def _identity_types(self) -> dict[str, pa.DataType]:
        schema = dict(_ID_FIELDS)
        schema["level"] = self._level_type()
        return schema

    def _empty_grid_table(self) -> pa.Table:
        columns = {name: pa.array([], t) for name, t in self._identity_types().items()}
        for name in (colnames.GRID_LATITUDE, colnames.GRID_LONGITUDE, colnames.GRID_VALUE):
            columns[name] = pa.array([], pa.float64())
        return pa.table(columns)

    def _apply_locations(self, lat: pa.Array, lon: pa.Array, options: LocationOptions) -> None:
        with self._location_lock:
            self._location_lat, self._location_lon = lat, lon
            self._located_cache.clear()

    def _apply_shapes(self, shape_set: Any, if_empty: str, cells: str) -> None:
        with self._location_lock:
            self._located_cache.clear()

    def _radius_km(self, var: _Var) -> float:
        """The earth radius (km) of the distances: ``earth_radius`` of the ``grid_mapping`` variable (metres), the mean
        of its ``semi_major_axis`` and ``semi_minor_axis`` (as GRIB does), else GRIB's default 6371.229 km."""
        name = var.array.attrs.get("grid_mapping")
        mapping = None
        if isinstance(name, str):
            first = [n for n in re.split(r"[\s:]+", name) if n]
            mapping = self._lookup(var.array.group, first[0]) if first else None
        attrs = mapping.attrs if mapping is not None else {}
        radius, major, minor = attrs.get("earth_radius"), attrs.get("semi_major_axis"), attrs.get("semi_minor_axis")
        if isinstance(radius, (int, float)) and radius > 0:
            return float(radius) / 1000.0
        if isinstance(major, (int, float)) and isinstance(minor, (int, float)) and major > 0 and minor > 0:
            return (float(major) + float(minor)) / 2000.0
        return _zarr_locations.DEFAULT_RADIUS_KM

    def _located(self, var: _Var) -> Located:
        """The locations inside the grid of ``var`` with their nearest grid points, computed once per grid (and
        radius) and shared by every field (time, level, member) on it."""
        selection = self._shapes
        if selection is None and (self._location_lat is None or self._locations is None):
            raise ArrowGenericException("No locations have been set on the reader")
        radius = self._radius_km(var)
        key = (var.grid.grid_id, radius)
        with self._location_lock:
            found = self._located_cache.get(key)
            if found is None and selection is not None:
                grid = var.grid
                hits, fraction = _zarr_locations.find_in_shapes(
                    grid.lat,
                    grid.lon,
                    grid.shape,
                    grid.axes,
                    radius,
                    selection.shape_set,
                    selection.cells,
                    selection.if_empty == "nearest",
                )
                passthrough = selection.passthrough.take(hits.rows)
                if fraction is not None:
                    passthrough = passthrough.add_column(2, "fraction", fraction)
                self.location_builds += 1
                found = self._located_cache[key] = Located(hits, passthrough, None, fraction)
            elif found is None:
                assert self._location_lat is not None and self._locations is not None
                grid = var.grid
                hits = _zarr_locations.find_nearest(
                    grid.lat, grid.lon, grid.shape, grid.axes, radius, self._location_lat, self._location_lon
                )
                options = self._location_options
                candidates = None
                if options.bilinear:
                    candidates = _zarr_locations.find_bilinear(
                        grid.lat, grid.lon, grid.axes, radius, hits, self._location_lat, self._location_lon
                    )
                elif not options.is_default:
                    depth = max(options.neighbours, _zarr_locations.VALID_CANDIDATE_DEPTH) if options.valid else options.neighbours
                    candidates = _zarr_locations.find_candidates(
                        grid.lat, grid.lon, radius, hits, self._location_lat, self._location_lon, depth, options.max_distance
                    )
                self.location_builds += 1
                found = self._located_cache[key] = Located(hits, self._locations.take(hits.rows), candidates)
            return found

    def extract_points(
        self,
        locations: TableLike,
        variables: str | Sequence[str] | None = None,
        *,
        nearest: Literal["cell", "valid"] = "cell",
        max_distance: float | None = None,
        neighbours: int = 1,
        interpolate: Literal["idw", "bilinear"] | None = None,
        local_time: bool = False,
        invalid_lat: Literal["drop", "raise", "clamp"] = "drop",
        height: str | None = None,
        model_height: Any = None,
        lapse_rate: float = 6.5,
        geometry: Literal["point", "wkb"] | None = None,
        geometry_point: Literal["location", "grid"] = "location",
        names: ColumnNames | None = None,
        longitudes: Longitudes | None = None,
        missing: Missing | None = None,
        variable_names: VariableNames | None = None,
        **selection: Any,
    ) -> pa.Table:
        """
        The values at ``locations`` of every selected field, planned across all the fields at once.

        This returns the table of ``with_locations(locations).where(**selection).to_table()`` (the same rows, order and
        schema, restricted to ``variables``), but the chunks of all the fields are grouped: each chunk's blosc header is
        fetched once (all headers with one ``get_many``), then only the blocks (or v3 inner chunks) holding the points
        (again one ``get_many``), and everything is decoded in parallel. The reader itself is not modified.

        Parameters
        ----------
        locations : str, os.PathLike or Arrow-like
            As in `with_locations`: columns ``lat`` and ``lon`` and any pass through columns.
        variables : str or sequence of str, optional
            Only these variables (as for the constructor); default all the variables of the reader.
        nearest, max_distance, neighbours, interpolate, local_time, invalid_lat, height, model_height, lapse_rate
            As in `with_locations`. Only the blocks holding the candidate grid points of the locations are read.
        geometry : {"point", "wkb"}, optional
            As in `to_table`: append a ``geometry`` column and GeoParquet metadata.
        geometry_point : {"location", "grid"}, default "location"
            As in `to_table`: the point of the geometry is the location itself, or the grid point its value came from.
        names : {"legacy", "v1"}, optional
            As in `to_table`: the column names, defaulting to `gribtoarrow.set_column_names`.
        longitudes : {"normalised", "file", "both"}, optional
            As in `to_table`: the longitude of the grid point, defaulting to `gribtoarrow.set_longitudes`.
        missing : {"null", "file"} or float, optional
            As in `to_table`: what a point missing under a bitmap holds, defaulting to the ``missing`` setting.
        variable_names : {"off", "eccodes", "noaa", "canonical"} or mapping, optional
            As in `to_table`: add the ``variable`` and ``units`` columns, defaulting to the ``variable_names`` setting.
        **selection
            Conditions on the fields, as in `where` (``variable``, ``level``, ``valid_time=slice(...)`` ...).
        """
        clone = self._clone(variables)
        clone._shapes = None
        clone.with_locations(
            locations,
            nearest=nearest,
            max_distance=max_distance,
            neighbours=neighbours,
            interpolate=interpolate,
            local_time=local_time,
            invalid_lat=invalid_lat,
            height=height,
            model_height=model_height if height is None or model_height is not None else self._height_source(),
            lapse_rate=lapse_rate,
        ).where(**selection)
        return clone._extract(
            geometry,
            geometry_point,
            colnames.resolve(names, self),
            _longitudes.resolve(longitudes, self),
            _missing.resolve(missing, self),
            _variables.resolve(variable_names, self),
        )

    def extract_shapes(
        self,
        shapes: Any,
        variables: str | Sequence[str] | None = None,
        label: str | Sequence[str] | None = None,
        properties: Sequence[str] | bool = False,
        if_empty: Literal["nearest", "skip"] = "nearest",
        cells: Literal["centre", "touched", "fraction"] = "centre",
        geometry: Literal["point", "wkb"] | None = None,
        names: ColumnNames | None = None,
        longitudes: Longitudes | None = None,
        missing: Missing | None = None,
        variable_names: VariableNames | None = None,
        **selection: Any,
    ) -> pa.Table:
        """
        The values at the grid points inside ``shapes`` of every selected field, planned across all the fields at once.

        This returns the table of ``with_shapes(shapes, ...).where(**selection).to_table()`` (the same rows, order and
        schema, restricted to ``variables``), with the chunk grouping of `extract_points`: only the blocks (or v3 inner
        chunks) holding grid points inside the shapes are read, all fields at once. The reader itself is not modified.

        Parameters
        ----------
        shapes, label, properties, if_empty, cells
            As in `with_shapes`.
        geometry : {"point", "wkb"}, optional
            As in `to_table`: append a ``geometry`` column (the grid point) and GeoParquet metadata.
        names : {"legacy", "v1"}, optional
            As in `to_table`: the column names, defaulting to `gribtoarrow.set_column_names`.
        longitudes : {"normalised", "file", "both"}, optional
            As in `to_table`: the longitude of the grid point, defaulting to `gribtoarrow.set_longitudes`.
        missing : {"null", "file"} or float, optional
            As in `to_table`: what a point missing under a bitmap holds, defaulting to the ``missing`` setting.
        variable_names : {"off", "eccodes", "noaa", "canonical"} or mapping, optional
            As in `to_table`: add the ``variable`` and ``units`` columns, defaulting to the ``variable_names`` setting.
        variables : str or sequence of str, optional
            Only these variables (as for the constructor); default all the variables of the reader.
        **selection
            Conditions on the fields, as in `where` (``variable``, ``level``, ``valid_time=slice(...)`` ...).
        """
        clone = self._clone(variables)
        clone._locations = None
        clone._location_lat = clone._location_lon = None
        clone.with_shapes(shapes, label=label, properties=properties, if_empty=if_empty, cells=cells).where(**selection)
        return clone._extract(
            geometry,
            names=colnames.resolve(names, self),
            longitudes=_longitudes.resolve(longitudes, self),
            missing=_missing.resolve(missing, self),
            namer=_variables.resolve(variable_names, self),
        )

    def _height_source(self) -> ZarrReader:
        source = self._clone(None)
        source._predicates, source._dim_filters, source._pushed = [], {}, []
        source._locations = source._shapes = source._height = None
        return source

    def _clone(self, variables: str | Sequence[str] | None) -> ZarrReader:
        """A copy of the reader with its own selection state (and only ``variables``), for `extract_points` /
        `extract_shapes`."""
        clone = copy.copy(self)
        clone._predicates = list(self._predicates)
        clone._conversions = dict(self._conversions)
        clone._located_cache = {}
        clone._iterator = None
        clone._dim_filters = dict(self._dim_filters)
        clone._pushed = list(self._pushed)
        if variables is not None:
            names = [variables] if isinstance(variables, str) else list(variables)
            missing = [n for n in names if not any(n in v.aliases for v in self._vars)]
            if missing:
                raise KeyError(f"Variables not found in the reader: {missing}")
            clone._vars = [v for v in self._vars if any(n in v.aliases for n in names)]
        return clone

    def _extract(
        self,
        geometry: Literal["point", "wkb"] | None = None,
        geometry_point: Literal["location", "grid"] = "location",
        names: ColumnNames = "legacy",
        longitudes: Longitudes = "normalised",
        missing: Missing = "null",
        namer: _variables.Namer | None = None,
    ) -> pa.Table:
        """The table of the selection (locations or shapes) of every field of this (cloned) reader, the points of all
        the fields read in one planned batch."""
        clone = self
        if geometry is not None:
            _geometry._check_encoding(geometry)
        _geometry._check_point(geometry_point)
        fields = list(iter(clone))
        requests: list[PartialRequest] = []
        owners: list[ZarrField] = []
        for field in fields:
            indexes = clone._located(field._var).fetch_index
            field._prefetched = pa.array([], pa.float64())
            if len(indexes):
                requests.append(field._request(indexes))
                owners.append(field)
        for field, raw in zip(owners, clone._source.gather(requests)):
            field._prefetched = field._var.array.finish(raw)
        tables = [
            clone._geometry_table(clone._field_table(field, True, missing, namer=namer), geometry, geometry_point)
            for field in fields
        ]
        if namer is not None:
            namer.warn()
        if not tables:
            empty = clone._empty_table(True)
            if namer is not None:
                empty = _variables.add_columns(empty, "", "")
            return colnames.apply(
                clone._geometry_table(empty, geometry, geometry_point), names, longitudes
            )
        return colnames.apply(pa.concat_tables(tables), names, longitudes)

    def location_cache_info(self) -> dict[str, int]:
        """The lookups of `with_locations` and `with_shapes`: ``grids`` held and ``builds`` done (one per grid)."""
        return {"grids": len(self._located_cache), "builds": self.location_builds}

    def _parameter_of(self, field: ZarrField) -> tuple[int | None, _variables.Parameter | None, str]:
        """By the paramId cfgrib records in the array, else by the variable's ERA5 or cfgrib name."""
        known = field.attrs.get("GRIB_paramId")
        param_id = int(known) if isinstance(known, (int, float)) and not isinstance(known, bool) and known else None
        parameter = _variables.find(param_id) if param_id else _variables.from_zarr_name(field.variable)
        return param_id, parameter, field.variable

    def _raw_key(self, field: ZarrField, name: str) -> Any:
        """Attributes of the array, then the coordinate of a dimension of that name, then ``path`` / ``group``."""
        var = field._var
        if name in var.array.attrs:
            return var.array.attrs[name]
        dims = var.array.dims
        if name in dims and dims.index(name) in var.others:
            return field._coord_value(dims.index(name))
        if name == "path":
            return var.array.path
        if name == "group":
            return var.array.group
        return None

    # ---- misc ------------------------------------------------------------------------------------------------------

    def cache_info(self) -> dict[str, int]:
        """The chunk cache: ``bytes`` held, ``entries``, ``hits`` and ``misses`` since the reader was created."""
        cache = self._source.cache
        return {"bytes": cache.nbytes, "entries": len(cache), "hits": cache.hits, "misses": cache.misses}

    def _plain_repr(self) -> str:
        return f"<ZarrReader {self.store!r} v{self.zarr_format}, {len(self._vars)} variables>"

    # the summary: the first line is the one-line form, then the sections which apply to a store (no editions, centres)
    _summary_hide = ("editions", "centres")
    _summary_noun = "field"

    def _source_name(self) -> str:
        return self._plain_repr()

    def _enumerate_for_summary(self) -> Iterator[ZarrField]:
        return self._enumerate()

    def _height_fields(self) -> Iterator[ZarrField]:
        # the first field of each variable: the ground does not move, and there may be a million time steps
        for var in self._vars:
            clone = self._clone(None)
            clone._vars = [var]
            yield from itertools.islice(clone._enumerate(), 1)


_ALL: Any = object()
