"""Partial reads of Zarr chunks: the point read planner of `ZarrReader` (blosc block ranges and v3 shard inner chunks).

Reading the values at some grid points of a field does not need the whole chunk the points live in:

* a **blosc** chunk is a sequence of independently compressed blocks (512 KB for ARCO ERA5) with a header listing where
  each block starts, so a point needs the 16+ byte header and the one block that holds it;
* a **sharded** (v3 ``sharding_indexed``) chunk is a shard of many inner chunks plus an index, so a point needs the
  index (one range request) and the inner chunk that holds it, and inside the inner chunk, again, the blosc blocks.

`_Planner.gather` plans *all* the requested points of *all* the fields at once. The unit of work is a *cell*: a chunk, or
an inner chunk of a shard. Requests are grouped by cell, then

1. cells already decoded in the chunk cache are served from it;
2. shard indexes (cached) are fetched for the sharded cells, all with one ``get_many``;
3. the blocks wanted of a cell are *predicted* from the blosc parameters of the array (one header per array is read
   first: every full chunk of an array has the same block size): a cell expected to need more than
   ``partial_threshold`` of its blocks is fetched whole at once, with no header probe;
4. the blosc headers (cached) of the other cells are fetched with one ``get_many`` (a fixed first range, usually all
   there is to know) and each cell is decided for real: the blocks to fetch, or the whole cell when they are more than
   ``partial_threshold`` of its blocks (or when blosc cannot be split);
5. the block ranges and the whole cells are fetched with one ``get_many`` (the store merges nearby ranges), the next
   batch of cells being fetched while this one is decoded;
6. only the blocks holding the wanted items are decompressed, in a thread pool (the native decoders release the GIL),
   also from a whole cell: a point read never decodes a whole chunk and does not fill the chunk cache.

The result is bit-identical to decoding the whole chunks: the same native decoders run, only on fewer blocks.
"""

from __future__ import annotations

import math
import struct
import threading
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.compute as _pc

if TYPE_CHECKING:
    from ._zarr import _Array, _Source

pc: Any = _pc

__all__ = ["DEFAULT_PARTIAL_THRESHOLD", "PartialRequest"]

#: Partial reads are used when the needed blocks are at most this fraction of the blocks of the chunk.
DEFAULT_PARTIAL_THRESHOLD = 0.5

#: The first bytes asked of a chunk: normally enough for the blosc header (16 bytes + 4 per block: 1.2 KB for the 294
#: blocks of an ARCO 3-D chunk), and a whole small chunk is then fetched with this one request.
HEADER_PROBE = 2048

_HEADER_CACHE_ENTRIES = 65_536
_INDEX_CACHE_ENTRIES = 1 << 20  # inner chunk entries, over all shards


#: cells fetched and decoded per round of `_Planner.gather` (bounds the compressed bytes held at once) ...
_BATCH_CELLS = 32
#: ... and the (estimated) compressed bytes of a round: a cell of a 85 MB chunk makes a round of its own (up to `_PREFETCH` + 1 rounds are in memory at once)
_BATCH_BYTES = 6 * 2**20
#: rounds being fetched at once (the fetching of a round does not wait for the decoding of the one before)
_PREFETCH = 3

#: what is known of the blosc chunks of an array which has been seen: all full chunks of an array share these
_PROBE = "probe"  # no prediction (memcpyed, blosc2, odd block size): read the header of every cell
_WHOLE = "whole"  # not blosc: every cell is read whole


class _Geometry:
    """Blosc parameters of the chunks of one array (from the first 16 bytes of one of them)."""

    __slots__ = ("blocksize", "cbytes", "nbytes", "typesize")

    def __init__(self, typesize: int, nbytes: int, blocksize: int, cbytes: int) -> None:
        self.typesize, self.nbytes, self.blocksize, self.cbytes = typesize, nbytes, blocksize, cbytes

    @staticmethod
    def parse(first: bytes) -> _Geometry | str:
        if len(first) < 16:
            return _PROBE
        flags = first[2]
        if flags & 0x2 or (flags & 0x5) == 0x5:  # memcpyed, or the extended blosc2 header
            return _PROBE
        typesize = first[3]
        nbytes, blocksize, cbytes = struct.unpack_from("<III", first, 4)
        if typesize <= 0 or blocksize <= 0 or nbytes <= 0 or blocksize % typesize:
            return _PROBE
        return _Geometry(typesize, nbytes, blocksize, cbytes)


class _Lru:
    """A small thread safe LRU keyed by anything hashable, bounded by a cost (default 1 per entry)."""

    def __init__(self, max_cost: int) -> None:
        self.max_cost = max_cost
        self._lock = threading.Lock()
        self._items: OrderedDict[Any, tuple[Any, int]] = OrderedDict()
        self._cost = 0

    def get(self, key: Any) -> Any:
        with self._lock:
            found = self._items.get(key)
            if found is None:
                return None
            self._items.move_to_end(key)
            return found[0]

    def put(self, key: Any, value: Any, cost: int = 1) -> None:
        with self._lock:
            old = self._items.pop(key, None)
            if old is not None:
                self._cost -= old[1]
            self._items[key] = (value, cost)
            self._cost += cost
            while self._cost > self.max_cost and len(self._items) > 1:
                _, (_, evicted) = self._items.popitem(last=False)
                self._cost -= evicted

    def __len__(self) -> int:
        return len(self._items)


class PartialRequest:
    """The values of one array at the flat positions ``indexes`` (int64, in the C order of the ``free`` dimensions) of
    the 2-D (or 1-D) slice where the dimensions in ``fixed`` (position -> index) are fixed."""

    __slots__ = ("array", "fixed", "free", "indexes")

    def __init__(
        self,
        array: _Array,
        fixed: Mapping[int, int],
        free: Sequence[int],
        indexes: pa.Array,
    ) -> None:
        self.array = array
        self.fixed = fixed
        self.free = tuple(free)
        self.indexes = (
            indexes if indexes.type == pa.int64() else indexes.cast(pa.int64())
        )


class _Cell:
    """One chunk, or inner chunk of a shard, with the items wanted from it and where its bytes are."""

    __slots__ = (
        "array",
        "coords",
        "data",
        "decoded",
        "header",
        "inner_linear",
        "items",
        "key",
        "length",
        "location",
        "offset",
        "parts",
        "pieces",
        "ranges",
        "values",
    )

    def __init__(self, array: _Array, coords: tuple[int, ...]) -> None:
        self.array = array
        self.coords = coords  # cell coordinates (inner chunk coordinates over the whole array when sharded)
        self.parts: list[tuple[int, int, pa.Array]] = []  # (request, slot, items)
        self.items: pa.Array | None = None
        self.key = ""  # store key of the object holding the bytes
        self.offset = 0  # where in that object they start
        self.length: int | None = None  # how many (None = unknown, to the end)
        self.location = "unknown"  # "unknown", "stored" or "empty" (absent chunk / empty inner chunk)
        self.data: bytes | None = None  # the whole stored bytes, once in hand
        self.header: bytes | None = None
        self.ranges: list[tuple[int, int]] | None = None
        self.pieces: list[tuple[int, bytes]] = []
        self.decoded: pa.Array | None = None  # the whole decoded cell
        self.values: pa.Array | None = None
        self.inner_linear = 0

    @property
    def cache_key(self) -> tuple[str, tuple[int, ...], bool]:
        return (self.array.path, self.coords, True)


def _flat(values: Any) -> pa.Array:
    if isinstance(values, pa.ChunkedArray):
        values = values.combine_chunks() if values.num_chunks != 1 else values.chunk(0)
    return values


def _concat(arrays: list[pa.Array]) -> pa.Array:
    return arrays[0] if len(arrays) == 1 else pa.concat_arrays(arrays)


class _Planner:
    def __init__(self, source: _Source, threshold: float) -> None:
        self.source = source
        self.threshold = threshold
        self.headers = _Lru(_HEADER_CACHE_ENTRIES)
        self.indexes = _Lru(_INDEX_CACHE_ENTRIES)
        self.geometry: dict[str, _Geometry | str] = {}  # per array path
        self._network: ThreadPoolExecutor | None = None

    # ---- decoding of whole cells -----------------------------------------------------------------------------------

    @staticmethod
    def decode_whole(array: _Array, data: bytes | None, masked: bool) -> pa.Array:
        mask = bool(masked and array.mask_fill)
        decoded = (
            array.core.decode_inner_chunk(data, mask)
            if array.sharded
            else array.core.decode_chunk(data, mask)
        )
        return _flat(pa.table(decoded).column(0))

    def _map(self, function: Any, items: Sequence[Any]) -> list[Any]:
        if len(items) <= 1:
            return [function(i) for i in items]
        return list(self.source._executor().map(function, items))

    # ---- locating cells --------------------------------------------------------------------------------------------

    def _address(self, cell: _Cell) -> None:
        """The store key of the object holding the cell (the shard when sharded)."""
        array = cell.array
        if array.sharded:
            chunk = tuple(c // n for c, n in zip(cell.coords, array.inner_count))
            inner = tuple(c % n for c, n in zip(cell.coords, array.inner_count))
            cell.key = array.key(chunk)
            linear = 0
            for i, n in zip(inner, array.inner_count):
                linear = linear * n + i
            cell.inner_linear = linear
        else:
            cell.key = array.key(cell.coords)
            cell.location = "stored"

    def locate(self, cells: Sequence[_Cell]) -> None:
        """Find the bytes of every sharded cell (reading the shard indexes not yet cached, in one ``get_many``)."""
        store = self.source.store
        wanted: dict[
            tuple[str, str], _Cell
        ] = {}  # (array path, shard key) -> a cell of the shard
        for cell in cells:
            if cell.array.sharded:
                if self.indexes.get((cell.array.path, cell.key)) is None:
                    wanted.setdefault((cell.array.path, cell.key), cell)
        if wanted:
            order = list(wanted.values())
            requests = []
            for cell in order:
                offset, length = cell.array.index_range
                requests.append((cell.key, offset, length))
            for cell, data in zip(order, store.get_many(requests)):
                if data is None:
                    continue  # a shard which is not stored: all its cells are empty (and it is not remembered)
                table = pa.table(cell.array.core.parse_shard_index(data))
                offsets = table.column("offset").to_pylist()
                sizes = table.column("nbytes").to_pylist()
                self.indexes.put(
                    (cell.array.path, cell.key), (offsets, sizes), len(offsets)
                )
        for cell in cells:
            if not cell.array.sharded:
                continue
            found = self.indexes.get((cell.array.path, cell.key))
            if found is None:
                cell.location = "empty"
                continue
            offsets, sizes = found
            offset, size = offsets[cell.inner_linear], sizes[cell.inner_linear]
            if offset < 0 or size < 0:
                cell.location = "empty"
            else:
                cell.location, cell.offset, cell.length = "stored", offset, size

    # ---- the whole cells -------------------------------------------------------------------------------------------

    def _whole_request(self, cell: _Cell) -> tuple[str, int | None, int | None]:
        if cell.array.sharded:
            return (cell.key, cell.offset, cell.length)
        return (cell.key, None, None)

    def load_cells(
        self,
        array: _Array,
        coords: Sequence[tuple[int, ...]],
        masked: bool,
        use_cache: bool,
    ) -> list[pa.Array]:
        """The decoded cells (flat, C order) of ``array`` at cell coordinates ``coords``, the cache and ``get_many`` used."""
        cells = [_Cell(array, c) for c in coords]
        for cell in cells:
            self._address(cell)
        self.locate(cells)
        pending: list[_Cell] = []
        requests: list[tuple[str, int | None, int | None]] = []
        owned: list[_Cell] = []
        waiting: list[tuple[_Cell, Any]] = []
        for cell in cells:
            if use_cache:
                kind, value = self.source.cache.claim((array.path, cell.coords, masked))
                if kind == "hit":
                    cell.decoded = value
                    continue
                if kind == "wait":
                    waiting.append((cell, value))
                    continue
                owned.append(cell)
            pending.append(cell)
            if cell.location == "stored":
                requests.append(self._whole_request(cell))
        try:
            datas = iter(self.source.store.get_many(requests))
            for cell in pending:
                cell.data = next(datas) if cell.location == "stored" else None
            decoded = self._map(
                lambda c: self.decode_whole(array, c.data, masked), pending
            )
        except BaseException as error:
            for cell in owned:
                self.source.cache.fail((array.path, cell.coords, masked), error)
            raise
        for cell, chunk in zip(pending, decoded):
            cell.decoded = chunk
            cell.data = None
        for cell in owned:
            assert cell.decoded is not None
            self.source.cache.put((array.path, cell.coords, masked), cell.decoded)
        for cell, future in waiting:
            cell.decoded = future.result()
        return [c.decoded for c in cells]  # type: ignore[misc]

    # ---- point gathering -------------------------------------------------------------------------------------------

    def _group(
        self, requests: Sequence[PartialRequest]
    ) -> tuple[dict[tuple[str, tuple[int, ...]], _Cell], list[Any]]:
        """Split every request by cell. Returns the cells and, per request, the permutation and the slots."""
        cells: dict[tuple[str, tuple[int, ...]], _Cell] = {}
        meta: list[Any] = []
        for ri, req in enumerate(requests):
            array = req.array
            array.require()
            shape, cs, cell, grid, inner = (
                array.shape,
                array.chunks,
                array.cell,
                array.grid,
                array.inner_count,
            )
            cstrides = array.cell_strides
            free = req.free
            idx = req.indexes
            if len(free) == 2:
                rows = pc.divide(idx, shape[free[1]])
                columns = pc.subtract(idx, pc.multiply(rows, shape[free[1]]))
                global_coords = [rows, columns]
            elif len(free) == 1:
                global_coords = [idx]
            else:
                raise NotImplementedError(
                    "Reading points needs one or two spatial dimensions"
                )
            # the fixed dimensions are the same for every point
            fixed_chunk = [0] * len(shape)
            fixed_inner = [0] * len(shape)
            item_base = 0
            for d in range(len(shape)):
                if d in free:
                    continue
                v = req.fixed.get(d, 0)
                fixed_chunk[d], w = divmod(v, cs[d])
                fixed_inner[d], w = divmod(w, cell[d])
                item_base += w * cstrides[d]
            components: list[
                tuple[Any, int]
            ] = []  # (values, size) of the cell id of a point
            item: Any = None
            inner_parts: list[tuple[Any, int]] = []
            for f, g in zip(free, global_coords):
                chunk = pc.divide(g, cs[f])
                within = pc.subtract(g, pc.multiply(chunk, cs[f]))
                components.append((chunk, grid[f]))
                if array.sharded:
                    ic = pc.divide(within, cell[f])
                    within = pc.subtract(within, pc.multiply(ic, cell[f]))
                    inner_parts.append((ic, inner[f]))
                term = pc.multiply(within, cstrides[f])
                item = term if item is None else pc.add(item, term)
            components += inner_parts
            item = pc.add(item, item_base)
            ident = components[0][0]
            for values, size in components[1:]:
                ident = pc.add(pc.multiply(ident, size), values)
            order = pc.sort_indices(ident)
            sorted_ident = ident.take(order)
            sorted_item = item.take(order)
            counts = pc.value_counts(sorted_ident)
            start = 0
            slots = 0
            for entry in counts.to_pylist():
                value, count = entry["values"], entry["counts"]
                # decode the cell id back into the coordinates
                rest = value
                sizes = [s for _, s in components]
                digits = []
                for s in reversed(sizes):
                    rest, digit = divmod(rest, s)
                    digits.append(digit)
                digits.reverse()
                nfree = len(free)
                chunk_coords = list(fixed_chunk)
                inner_coords = list(fixed_inner)
                for k, f in enumerate(free):
                    chunk_coords[f] = digits[k]
                    if array.sharded:
                        inner_coords[f] = digits[nfree + k]
                cell_coords = tuple(
                    c * n + i for c, n, i in zip(chunk_coords, inner, inner_coords)
                )
                key = (array.path, cell_coords)
                found = cells.get(key)
                if found is None:
                    found = cells[key] = _Cell(array, cell_coords)
                found.parts.append((ri, slots, sorted_item.slice(start, count)))
                start += count
                slots += 1
            meta.append((order, slots))
        return cells, meta

    def gather(self, requests: Sequence[PartialRequest]) -> list[pa.Array]:
        """The values (flat, in the dtype of the array, null where the array masks its fill value) of every request."""
        cells, meta = self._group(requests)
        todo = list(cells.values())
        for cell in todo:
            cell.items = _concat([p[2] for p in cell.parts])
            self._address(cell)
        # decoded cells already in the cache
        cache = self.source.cache
        rest: list[_Cell] = []
        for cell in todo:
            found = cache.peek(cell.cache_key)
            if found is None:
                rest.append(cell)
            else:
                cell.decoded = found
        self._learn_geometry(rest)
        batches = self._batches(rest)
        # in batches, so that the compressed bytes of thousands of chunks are not all in memory at once; the network
        # side of the next batch (locating, probing, fetching) runs while the current one is decoded
        if len(batches) == 1:
            self._decode(*self._fetch(batches[0]))
        elif batches:
            if self._network is None:
                self._network = ThreadPoolExecutor(max_workers=_PREFETCH, thread_name_prefix="gribtoarrow-zarr-net")
            window = [self._network.submit(self._fetch, b) for b in batches[:_PREFETCH]]
            for k in range(len(batches)):
                state = window[k].result()
                if k + _PREFETCH < len(batches):
                    window.append(self._network.submit(self._fetch, batches[k + _PREFETCH]))
                self._decode(*state)

        # hand the values back to the requests
        slots: list[list[pa.Array | None]] = [[None] * n for _, n in meta]
        for cell in todo:
            values = cell.values
            if values is None:
                assert cell.decoded is not None
                values = cell.decoded.take(cell.items)
            position = 0
            for ri, slot, items in cell.parts:
                slots[ri][slot] = values.slice(position, len(items))
                position += len(items)
        out = []
        for (order, _), parts in zip(meta, slots):
            joined = _concat(parts)  # type: ignore[arg-type]
            out.append(joined.take(pc.sort_indices(order)))
        return out

    # ---- what is known of an array: predicting instead of probing ---------------------------------------------------

    def _learn_geometry(self, cells: Sequence[_Cell]) -> None:
        """Read the blosc header of one cell of every array not seen yet, so that the other cells can be predicted."""
        if self.threshold <= 0:
            return
        samples: dict[str, _Cell] = {}
        for cell in cells:
            path = cell.array.path
            if cell.array.partial and path not in self.geometry and path not in samples:
                samples[path] = cell
        if not samples:
            return
        chosen = list(samples.values())
        self.locate(chosen)
        self._fetch_headers([c for c in chosen if c.location != "empty"], learn=True)

    def _predicted_fraction(self, cell: _Cell) -> float | None:
        """The fraction of the blocks of the cell its items touch, worked out from the geometry of the array (1.0 when
        every cell of the array is read whole); None when it cannot be predicted."""
        geometry = self.geometry.get(cell.array.path)
        if geometry is None or geometry == _PROBE:
            return None
        if geometry == _WHOLE:
            return 1.0
        assert isinstance(geometry, _Geometry) and cell.items is not None
        items = cell.items
        if not len(items):
            return None
        blocks = pc.count_distinct(pc.divide(pc.multiply(items, geometry.typesize), geometry.blocksize)).as_py()
        return blocks / -(-geometry.nbytes // geometry.blocksize)

    def _predicts_whole(self, cell: _Cell) -> bool:
        """True when the predicted blocks are more than the threshold: the whole cell is then fetched without probing
        it. Only a prediction: the header of the data fetched is the one decoded with, so a cell which differs from the
        others is still read correctly."""
        fraction = self._predicted_fraction(cell)
        return fraction is not None and fraction > self.threshold

    def _batches(self, cells: Sequence[_Cell]) -> list[list[_Cell]]:
        out: list[list[_Cell]] = []
        current: list[_Cell] = []
        size = 0
        for cell in cells:
            geometry = self.geometry.get(cell.array.path)
            estimate = 0
            if isinstance(geometry, _Geometry):
                fraction = self._predicted_fraction(cell)
                estimate = int(geometry.cbytes * (1.0 if fraction is None else fraction))
            if current and (len(current) >= _BATCH_CELLS or size + estimate > _BATCH_BYTES):
                out.append(current)
                current, size = [], 0
            current.append(cell)
            size += estimate
        if current:
            out.append(current)
        return out

    # ---- one batch ---------------------------------------------------------------------------------------------------

    def _fetch(self, batch: list[_Cell]) -> tuple[list[_Cell], list[_Cell]]:
        """Locate the cells, decide for each the blocks or the whole bytes, and fetch them. Returns ``(partial, whole)``."""
        self.locate(batch)
        partial_ok = self.threshold > 0
        whole: list[_Cell] = []
        probing: list[_Cell] = []
        for cell in batch:
            if cell.location == "empty" or not (partial_ok and cell.array.partial):
                whole.append(cell)
            elif self.headers.get((cell.key, cell.offset)) is None and self._predicts_whole(cell):
                whole.append(cell)  # no probe: it would be followed by the whole cell anyway
            else:
                probing.append(cell)
        partial: list[_Cell] = []
        if probing:
            self._probe(probing, partial, whole)
        self._fetch_ranges(partial, whole)
        return partial, whole

    def _fetch_headers(self, probing: list[_Cell], learn: bool = False) -> None:
        """Get the blosc header of each cell (cached headers are reused). Sets ``cell.header``; ``cell.data`` when the
        probe brought the whole cell; ``location = "empty"`` for a cell not stored. ``learn``: only to warm the header
        and geometry caches (the cells are read again)."""
        store = self.source.store
        need: dict[tuple[str, int], list[_Cell]] = {}
        for cell in probing:
            header = self.headers.get((cell.key, cell.offset))
            if header is not None:
                cell.header = header
            else:
                need.setdefault((cell.key, cell.offset), []).append(cell)
        if not need:
            return
        keys = list(need)
        requests = []
        for key, offset in keys:
            length = need[(key, offset)][0].length
            requests.append((key, offset, HEADER_PROBE if length is None else min(length, HEADER_PROBE)))
        fetched = store.get_many(requests)
        more: list[tuple[tuple[str, int], int]] = []
        for k, first, request in zip(keys, fetched, requests):
            members = need[k]
            if first is None:  # the chunk is not stored: fill
                if not learn:
                    for cell in members:
                        cell.location = "empty"
                continue
            array = members[0].array
            complete = len(first) < request[2] or (
                members[0].length is not None and len(first) >= members[0].length
            )  # type: ignore[operator]
            try:
                hl = array.core.blosc_header_length(first[:16])
            except ValueError:  # not blosc after all: the whole chunk
                self.geometry[array.path] = _WHOLE
                if complete and not learn:
                    for cell in members:
                        cell.data = first
                continue
            if learn or array.path not in self.geometry:
                self.geometry[array.path] = _Geometry.parse(first)
            if complete:  # the whole object came with the probe
                if hl <= len(first):
                    self.headers.put(k, first[:hl])
                if not learn:
                    for cell in members:
                        cell.data = first
                continue
            if hl > len(first):
                more.append((k, hl))
            else:
                self._set_header(k, members, first[:hl])
        if more:
            extra = store.get_many([(k[0], k[1], hl) for k, hl in more])
            for (k, hl), data in zip(more, extra):
                if data is not None and len(data) >= hl:
                    self._set_header(k, need[k], data[:hl])

    def _probe(self, probing: list[_Cell], partial: list[_Cell], whole: list[_Cell]) -> None:
        """Get the blosc header of each cell and decide: the blocks to fetch (``partial``) or the whole cell."""
        self._fetch_headers(probing)
        for cell in probing:
            if cell.location == "empty" or cell.data is not None or cell.header is None:
                whole.append(cell)
                continue
            core = cell.array.core
            fraction = core.blocks_fraction(cell.header, cell.items)
            if fraction < 0 or fraction > self.threshold:
                whole.append(cell)
                continue
            plan = core.blosc_plan(cell.header, cell.items)
            if plan is None:
                whole.append(cell)
            else:
                cell.ranges = plan
                partial.append(cell)

    def _set_header(self, key: tuple[str, int], members: list[_Cell], header: bytes) -> None:
        self.headers.put(key, header)
        for cell in members:
            cell.header = header

    def _fetch_ranges(self, partial: list[_Cell], whole: list[_Cell]) -> None:
        """Fetch the blocks of the partial cells and the whole cells that are not in hand (one ``get_many``)."""
        requests: list[tuple[str, int | None, int | None]] = []
        for cell in partial:
            assert cell.ranges is not None
            for offset, length in cell.ranges:
                requests.append((cell.key, cell.offset + offset, length))
        fetching = [c for c in whole if c.location == "stored" and c.data is None]
        requests.extend(self._whole_request(c) for c in fetching)
        datas = self.source.store.get_many(requests) if requests else []
        position = 0
        for cell in partial:
            assert cell.ranges is not None
            pieces = []
            for offset, _ in cell.ranges:
                piece = datas[position]
                position += 1
                if piece is None:
                    raise FileNotFoundError(cell.key)
                pieces.append((offset, piece))
            cell.data = None
            cell.pieces = pieces
        for cell in fetching:
            cell.data = datas[position]
            datas[position] = None  # the cell owns the compressed bytes now: freed as soon as it is decoded
            position += 1

    def _decode(self, partial: list[_Cell], whole: list[_Cell]) -> None:
        """Decode the requested items of the cells. A whole cell is *not* decoded whole: only the blocks holding its
        items are decompressed from the bytes in hand, and nothing enters the chunk cache (the items of every request
        for a cell are decoded together, and a point read rarely meets the same chunk again; whole-field reads use
        the cache)."""
        whole_set = set(whole)

        def decode(cell: _Cell) -> None:
            array = cell.array
            assert cell.items is not None
            mask = bool(array.mask_fill)
            if cell in whole_set:
                data = cell.data if cell.location == "stored" else None
                cell.data = None
                if data is not None and array.partial and self.threshold > 0:
                    try:
                        header = data[: array.core.blosc_header_length(data[:16])]
                        out = array.core.blosc_decode_items(header, [(0, data)], cell.items, mask)
                    except ValueError:  # not decodable by blocks: decode the whole cell
                        pass
                    else:
                        cell.values = _flat(pa.table(out).column(0))
                        return
                cell.values = self.decode_whole(array, data, True).take(cell.items)
            else:
                out = array.core.blosc_decode_items(cell.header, cell.pieces, cell.items, mask)
                cell.values = _flat(pa.table(out).column(0))
                cell.pieces = []

        self._map(decode, [*partial, *whole])


def cell_geometry(
    core: Any, chunks: Sequence[int], shape: Sequence[int]
) -> dict[str, Any]:
    """The geometry of the cells of an array: the inner chunks when sharded, else the chunks."""
    sharded = bool(core.is_sharded)
    cell = tuple(core.inner_chunks) if sharded else tuple(chunks)
    grid = tuple(math.ceil(s / c) if c else 0 for s, c in zip(shape, cell))
    strides = [1] * len(cell)
    for i in range(len(cell) - 2, -1, -1):
        strides[i] = strides[i + 1] * cell[i + 1]
    inner_count = tuple(c // i for c, i in zip(chunks, cell))
    return {
        "sharded": sharded,
        "cell": cell,
        "cell_grid": grid,
        "cell_strides": tuple(strides),
        "inner_count": inner_count,
    }
