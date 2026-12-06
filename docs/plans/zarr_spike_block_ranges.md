# T0.2 spike: blosc block-range reads vs xarray on ARCO-ERA5

Script: `benchmarks/zarr/spike_block_ranges.py` (scratch venv, nothing added to project deps: blosc2 4.17, zarr 3.4.2,
xarray 2026.12, fsspec, requests). Raw numbers: `benchmarks/zarr/results/spike_block_ranges.json`.

Store: `.../ar/full_37-1h-0p25deg-chunk-1.zarr-v3` (Zarr v2). 100 points: `np.random.default_rng(0)`, nearest grid index
(lat index 0 = +90, descending; lon index 0 = 0 deg), start 2020-01-01T00 (time index 1,052,000).

## Methods

- **(a) block ranges.** Per chunk: one Range GET of the first 1,536 bytes (16-byte blosc header + offset table; 48 B for
  2-D and 1,192 B for 3-D, so 1,536 always covers it). Compute the blocks holding the wanted flat indices
  (`item * 4 // blocksize`), turn each into `[bstart, next_larger_bstart)`, merge adjacent ranges, fetch the ranges on a
  thread pool (32), place header + ranges at their true offsets in a zero-filled buffer of `cbytes` and call
  `blosc2_getitem` (one call per needed block, whole block) from a thread pool.
  **python-blosc2 4.17 does not expose `getitem`** (only `decompress`/`decompress2`, and the extension has no
  exported `blosc1_getitem` symbol). It ships `lib/libblosc2.dylib`; **ctypes against `blosc2_getitem(src, srcsize,
  start, nitems, dest, destsize)` worked first time** (call `blosc2_init()` once). Bytes/requests are counted in my
  own `Fetcher` (sum of response-body lengths; cold header cache in every run, so header bytes are included).
- **(b) xarray.** `xr.open_zarr(url, consolidated=True)` (default dask chunks = zarr chunks), `ds[var].isel(time=slice,
  latitude=DataArray(dim="point"), longitude=DataArray(dim="point"), [level=[...]]).load()`. Bytes/requests counted by
  patching `fsspec...HTTPFileSystem._cat_file` (every zarr GET goes through it) and summing returned lengths. `open_zarr`
  itself costs 213,300 B / 28 requests / about 1 s and is excluded from the table (it is one-off).
  `zarr<3` does not work with current xarray, so (b) used zarr 3 (which reads v2).

## Results

Timings are indicative only (home network, other agents active; runs are `a` then `b` sequentially). Bytes and requests
are the primary metric. Wall time is the median of 3 runs (all in the JSON) unless marked.

| Scenario | chunks | method | bytes | requests | wall s (runs) |
|---|---|---|---|---|---|
| **S1** `2m_temperature`, 100 pts x 7 d | 168 | (a) block ranges | 393.6 MB | 336 | 55.8, 54.7, 56.2 |
| | | (b) xarray | 393.3 MB | 168 | 52.9, 52.0, 68.5 |
| **S2** `temperature` 500/850/1000 hPa, 100 pts x 24 h | 24 | (a) block ranges | 179.7 MB | 96 | 36.9, 25.6, 22.8 |
| | | (b) xarray, run for 3 h only | 255.7 MB (3 h) | 3 | 32.4, 29.7, 30.8 |
| | | (b) extrapolated x8 to 24 h | **2,045 MB** | 24 | about 246 (extrapolated) |
| X1 `2m_temperature`, **1 pt** x 7 d | 168 | (a) | 47.4 MB | 336 | 8.6, 8.7, 8.9 |
| | | (b) (1 run) | 393.3 MB | 168 | 44.3 |
| X2 `2m_temperature`, 10 pts x 7 d | 168 | (a) | 299.9 MB | 504 | 36.8, 36.4, 36.4 |
| | | (b) (1 run) | 393.3 MB | 168 | 44.6 |
| X3 `temperature`, **1 level x 1 pt** x 24 h | 24 | (a) | 6.8 MB | 48 | 3.2, 3.2, 3.4 |
| | | (b) 1 h only (1 run) | 85.2 MB (1 h) | 1 | 10.9 |
| | | (b) extrapolated x24 | 2,046 MB | 24 | about 262 (extrapolated) |

X1 to X3 are extras (not requested) that show where the technique pays.

Blocks decoded: S1 1,344 (8 per chunk), S2 648 (27 per chunk), X1 168, X2 1,008, X3 24.

### Bit identity

Every comparison is **bit-identical** (`uint32` view equality; 0 mismatches, max abs diff 0.0): S1 16,800 values,
S2 900 values (the first 3 h that xarray ran), X1 168, X2 1,680, X3 1. No NaNs involved.

## Findings

1. **The technique works and is exact.** `blosc2_getitem` on a zero-filled sparse buffer decodes the fetched blocks
   correctly, with no need to rewrite anything.
2. **The gain is bounded by how many distinct 512 KB blocks the points touch.** A 2-D chunk has only 8 blocks (about 91
   latitude rows each). 100 random global points touch all 8 in every chunk, so S1 downloads the same 393 MB as xarray
   (and doubles the request count: header GET + block GET). **No win for scattered point sets on 2-D fields**; 10 random
   points still touch about 6 of 8 blocks (24% saving), 1 point gives 8.3x fewer bytes (47 vs 393 MB) and about 5x less
   wall time.
3. **3-D variables are where it pays.** A level plane is about 7.9 blocks, so 3 levels x 100 points need 27 of 294
   blocks per chunk: 7.5 MB vs 85 MB per hour (**11.4x fewer bytes**, about 10x less wall time on a slow link). One
   level x one point: 1 block, 284 KB vs 85 MB (**300x**).
4. For 2-D fields the practical win depends on spatial locality of the requested points (a regional box or station set
   in one latitude band touches a few blocks); a latitude-sorted selection helps. The plan's "8x for 2-D" is the
   single-point best case, not the 100-random-point case.
5. Wall time is dominated by bandwidth on this link (about 7 MB/s for S1 in both methods), so (a) and (b) tie when the
   bytes tie. Python overhead of (a) is small (CPU is not the limit here).

## Pitfalls found (all handled in the spike)

- **Block size.** `blocksize = 524288` bytes (512 KB = 131,072 float32 items), from the header, not an assumption (the
  zarr metadata says `blocksize: 0` = auto). Always read it from each chunk header.
- **Shuffle is per block** and the decode unit is a block: you can only decode whole blocks, not single elements, so
  cost is one block (512 KB output) per distinct block touched. `blosc2_getitem(start, nitems)` takes `start` and
  `nitems` in units of `typesize` (items), not bytes, which is a trap.
- **Last partial block.** `nbytes % blocksize != 0` (2-D: 482,944 B; 3-D: 43,136 B). The last block is shorter, so
  `nitems` must be clipped to `nbytes/typesize - first`, otherwise `getitem` errors. It is also stored as **one
  stream** (see next point).
- **Streams per block (blosc1 split).** Full blocks hold **4 streams** (one per byte-plane, each prefixed by an int32
  compressed size; e.g. `[129429, 127818, 35745, 524]`); the last partial block holds 1 stream. Flags byte = 33 (0x21):
  byte-shuffle + lz4, **not** memcpyed and **not** dont-split. We never parse streams ourselves: libblosc2 does it.
- **Block extent comes from the next offset.** The offset table gives only block starts, so a block's end = the next
  larger start (or `cbytes`). The table is not guaranteed monotonic by the format (multi-threaded compressors), so sort
  rather than assume `bstarts[i+1]`. In this store it was monotonic.
- **memcpyed chunks** (flag 0x2, incompressible data): there is no offset table, raw bytes follow the 16-byte header.
  Handled in the spike but never seen in ERA5 (no such chunk in the runs). The C++ code must handle it.
- **Header size is not known up front.** `16 + 4 * ceil(nbytes / blocksize)`; fetching a fixed 1,536 bytes covers the
  observed sizes and a second request is the fallback. Better: cache `(typesize, nbytes, blocksize, cbytes)` per
  array, since they are identical for every chunk, and fetch the offset table only (one range per chunk, can be merged
  with the first block range when the table length is predictable).
- **Zero-filled buffer is a spike shortcut.** `np.zeros(cbytes)` is lazy (calloc) but for a 85 MB 3-D chunk it is still
  a large virtual allocation per chunk. The C++ code should instead build a compact chunk (header, rewritten offset
  table pointing at packed blocks, updated `cbytes`) or decode blocks directly with a block-level API (below).
- **Request count doubles** with a cold header cache (header GET + block GET per chunk). Headers can be cached across
  calls, or fetched in the same request as the first block when the position is known.
- `xarray` + `zarr<3`: current xarray needs zarr 3 (`open_group(zarr_format=...)`); `zarr 2.18` fails.

## Recommendation: GO, scoped

**Go for T2.6/T2.7**, with the claim stated honestly:

- Strong win (about 10x to 300x fewer bytes and wall time) for **3-D variables** (levels subsets) and for **few
  points / spatially clustered points on 2-D** fields.
- **No byte win for 100+ scattered global points on 2-D fields**; there it ties with xarray on bytes (still saves
  decompression and Python/Dask overhead, which this spike did not show because it is network bound). The planner
  should skip the header round trip and fetch whole chunks when the needed blocks cover nearly all blocks (for example
  >= 6 of 8) to avoid the extra request per chunk.
- Bit-exact with xarray in every scenario.

### What the C++ code needs from c-blosc2

- Link c-blosc2 (BSD) with lz4 (and zstd, zlib for other stores); call `blosc2_init()` once.
- Header parse (16 bytes, blosc1 format, version byte 2; also accept blosc2 headers if other stores use them):
  `typesize`, `nbytes`, `blocksize`, `cbytes`, flags (memcpyed 0x2, shuffle 0x1, bitshuffle 0x4, dont-split 0x10, compcode
  `flags >> 5`). `blosc2_cbuffer_sizes` / `blosc1_cbuffer_metainfo` give most of this.
- Block-range decode: `blosc2_getitem(src, srcsize, start_item, nitems, dest, destsize)` (or
  `blosc2_getitem_ctx` with a per-thread `blosc2_context` from `blosc2_create_dctx`, to avoid per-call context setup;
  this is what python-blosc2 itself uses, `blosc2_getitem_bytes_ctx` is the byte-addressed variant). It requires the
  buffer to contain the header, the offset table, and the needed blocks at their original offsets (so, in practice,
  a compacted chunk with a rewritten offset table, or a sparse buffer), and does the shuffle and stream splitting.
- Ours to write: offset-table-based range planning (merge adjacent ranges, sort for block ends), last-block clipping,
  memcpyed path, the all-blocks-needed shortcut, and the (chunk, point) to (block, in-block index) mapping.
- Thread-safety: decode with a dctx per worker thread, GIL released; fetching stays in Python as planned.
