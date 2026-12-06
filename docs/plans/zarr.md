# Zarr support for gribtoarrow: investigation and plan

Status: approved scope (2026-12-06), see §7. Nothing implemented yet.

## 1. What the data looks like (measured, not assumed)

Google's ARCO-ERA5 (`gs://gcp-public-data-arco-era5/ar/`, public, served over HTTPS at
`https://storage.googleapis.com/gcp-public-data-arco-era5/...`):

- 19 stores. Despite the name, `full_37-1h-0p25deg-chunk-1.zarr-v3` is **Zarr format 2**, with consolidated
  metadata (`.zmetadata`). 277 arrays.
- Every array is `<f4` (float32) except the coordinates. The compressor is `blosc` (lz4, clevel 5, byte shuffle, auto
  blocksize), with no filters, `fill_value = NaN`, and C order.
- The chunk is **one hour, the whole globe**:
  - 2-D variables: `2m_temperature` has shape `[1323648, 721, 1440]` and chunks `[1, 721, 1440]`. That is 4.15 MB
    uncompressed and 2.34 MB compressed per hour.
  - 3-D variables: `temperature` has shape `[1323648, 37, 721, 1440]` and chunks `[1, 37, 721, 1440]`. That is
    154 MB uncompressed and **85 MB compressed per hour**, with all 37 levels in one chunk.
- Time is `int64` "hours since 1900-01-01", and the latitude is a 1-D regular grid.
- **Blosc block structure** (read from real chunk headers with 16-byte HTTP range requests, which return 206):
  - Blosc splits each chunk into independently compressed blocks of 512 KB, and the header carries the block start
    offsets.
  - `2m_temperature` has 8 blocks per chunk, and the header plus offsets is 48 bytes.
  - `temperature` has 294 blocks per chunk, and the header plus offsets is 1,192 bytes.

  So the value at one point (and one level) needs only **one block**:
  - about 0.3 MB instead of 2.34 MB for 2-D (about 8x less, for one point or clustered points: see §3);
  - about 0.3 MB instead of 85 MB for 3-D (about 290x less).

  This is the Zarr equivalent of ECMWF's gribjump, and it is the biggest opportunity (see §3).

**Consequence:** with this chunking, a point time series is very expensive in xarray. One year of hourly 2 m temperature
at one point downloads and decompresses 8,760 whole chunks: about 20 GB for 2-D, or about 745 GB for a 3-D variable.

## 2. Library options

| Option | Lang / licence | v2 / v3 / sharding | Codecs | Partial (block) reads | Cloud I/O | Wheel / build impact | Verdict |
|---|---|---|---|---|---|---|---|
| **TensorStore** (Google) | C++ / Apache-2.0 | yes / yes / yes | blosc, zstd, gzip, ... | chunk-level; not blosc-block ranges | built in (GCS, S3, HTTP), async | very heavy: abseil, grpc/curl, Bazel-first (CMake possible), +10–20 MB | Fastest general engine and the reference for benchmarks. Too heavy to vendor first; possible optional backend later |
| **zarrs** (Rust) via `zarrs_ffi` | Rust / MIT-Apache | yes / yes / yes | full | yes, partial decoders | via object_store | needs a Rust toolchain in cibuildwheel; the FFI "supports only a small subset of the API" (docs) | Strong engine, but the C API is too thin today |
| **libzarr** (kharchenkolab) | C++17 header-only | yes / yes / yes | (check) | (check) | no | light | New, maturity unknown. Evaluate in T0.3 |
| **z5** | C++ header-only | v2 + N5 / no / no | blosc, zlib, ... | no | no | light | Not maintained enough for v3 |
| **xtensor-zarr** | C++ | v3 (old draft) | | | | | Stale |
| **Own minimal reader** (recommended start) | C++: c-blosc2 (BSD), zstd (BSD), zlib; JSON via vendored nlohmann/json (MIT) | v2 first, v3 + sharding next | blosc (reads blosc1 chunks), zstd, zlib/gzip, crc32c | **yes**: block-level, via `blosc2_getitem` / the header block offsets | Python side (urllib now, obstore/fsspec optional) | +1–2 MB, built in the existing deps script | Control over the partial-read path and direct Arrow output; small |

Recommendation:
- **Start with our own minimal reader.** The decode and gather is native C++ with the GIL released. I/O stays in Python,
  reusing `gribtoarrow._remote` (range fetches on a thread pool), with optional fast backends (obstore, fsspec) when
  installed.
- **Keep TensorStore as the benchmark reference**, and as a possible optional backend (Phase 4).
- **Revisit zarrs** if `zarrs_ffi` grows partial-decoder coverage.

## 3. Can we beat xarray on Zarr? Where, and where not

Likely wins (hypotheses to measure in T3.2):

1. **Points × long time windows** (the headline). Fetch each chunk's 48-byte to 1.2 KB header once (cacheable), then
   only the blocks containing the requested points, decompressing only those blocks in C++. xarray, zarr-python and
   TensorStore all read whole chunks, unless sharded inner chunks exist, and ARCO has none.
   **Measured in T0.2** (`docs/plans/zarr_spike_block_ranges.md`, bit-identical to xarray in every case):
   - 3-D variables: 3 levels × 100 points needs 27 of 294 blocks, 11.4x fewer bytes; 1 level × 1 point about 300x.
   - 2-D, one point (or spatially clustered points): 8.3x fewer bytes, about 5x less wall time.
   - 2-D, 100 scattered global points: **no gain**, they touch all 8 blocks of every chunk. 10 scattered points: 24 % fewer.
   So the planner (T2.7) falls back to whole-chunk fetches when the needed blocks cover most of a chunk, and the README
   claims the gain for 3-D and clustered points only.
2. **Many chunks, no per-chunk Python overhead.** Concurrent range fetches plus GIL-free decode, with no Dask graph of
   thousands of tasks.
3. **Arrow and Parquet output directly.** No pandas or xarray materialisation, streaming with bounded memory: the same
   machinery as GRIB (`map`, `to_table`, `to_parquet`).
4. **The same nearest-point and location semantics as GRIB.** Regular grids get O(1) index arithmetic, which is faster
   than `.sel(method="nearest")` and doesn't have its 0/360 seam bug (see the GRIB benchmarks).

Where xarray stays better, and should be said in the README:
- Lazy, labelled n-dimensional arrays, arithmetic, resampling, alignment across datasets, and Dask-distributed scale.
- **Writing** Zarr (out of scope here).
- Bulk full-field reads into numpy: zarr-python 3 (async) and TensorStore are already near I/O-bound. We'd aim for
  parity, not a big win.

## 4. One API over GRIB and Zarr

GRIB is a stream of 2-D fields with key/value metadata. Zarr is n-dimensional arrays with CF attributes. The common unit
is a **field**: one horizontal 2-D slice (the whole grid) at fixed values of every other dimension (variable, time,
level, member). An ERA5 Zarr hour × level × variable is the analogue of one GRIB message.

```python
# gribtoarrow/_api.py
class Field(Protocol):
    variable: str            # GRIB shortName | Zarr array name (or CF standard_name/short_name attribute)
    level: float | None
    level_type: str | None   # GRIB typeOfLevel | Zarr level coordinate name/units
    valid_time: datetime.datetime
    reference_time: datetime.datetime | None
    step: int | None
    member: int | None
    units: str | None
    grid_id: str             # md5GridSection | hash of the lat/lon coordinates
    def get_data(self) -> pa.Table: ...                  # Latitudes, Longitudes, Values
    def get_data_with_locations(self) -> pa.Table: ...   # same schema for both formats

class FieldReader(Protocol):
    def __iter__(self) -> Iterator[Field]: ...
    def with_locations(self, locations: TableLike) -> Self: ...
    def with_conversions(self, conversions: TableLike) -> Self: ...
    def where(self, **selection: Any) -> Self: ...       # variable=, level=, valid_time=slice(...), member=
    def map(self, func: Callable[[Field], T], *, max_workers: int | None = None, ordered: bool = True) -> Iterator[T]: ...
    def to_table(self, max_workers: int | None = None) -> pa.Table: ...
    def to_parquet(self, path: str, **kw: Any) -> list[str]: ...

def open(source: str | os.PathLike | bytes, **kwargs: Any) -> FieldReader: ...   # gribtoarrow.open
```

- **Dispatch rules** for `open`:
  - GRIB: magic `GRIB` in the first 4 bytes, or `.grib`/`.grb`/`.grib2` suffixes; `bytes` input; or a URL with an
    `.idx` next to it, which goes to `GribReader.from_url`.
  - Zarr: a directory or URL with `.zmetadata`/`.zgroup`/`.zarray` (v2) or `zarr.json` (v3), or a `.zarr` suffix.
  - `gs://` and `s3://` are mapped to public HTTPS endpoints when anonymous.
  - Explicit `format="grib"|"zarr"` overrides the rules.
- **Shared code:** the generic `map`, `to_table`, `to_parquet`, `where` and conversion logic lives on a base class.
  Each backend supplies field enumeration, per-field decode and the nearest-index builder. The C++ k-d tree
  (`src/kdtree.hpp`) becomes grid-agnostic and is reused for curvilinear Zarr grids. Regular lat/lon grids use index
  arithmetic.
- **Format-specific extras stay on the concrete classes:**
  - GRIB: `try_get_key`, eccodes keys, `.idx` subsetting.
  - Zarr: `ZarrReader.extract_points(locations, variables, time=slice(...), level=...)` (the block-range fast path),
    plus CF attributes.
- **Backward compatible:** `GribReader` and `GribMessage` keep every current method. `GribMessage` gains the `Field`
  properties as aliases (`variable` → `get_short_name()` etc.).

## 5. Task plan

Model guide:
- **Sonnet:** design, C++ and concurrency, and anything needing judgement or verification.
- **Haiku:** mechanical, well-specified edits, scripts, fixtures, docs.

Every task:
- runs on its own branch or worktree off `main`;
- stages explicit paths only;
- keeps tests green (`pytest`, `ty check --error-on-warning`, `ruff check gribtoarrow`);
- reports a concise summary plus commits.

### Phase 0: spikes and decisions (go/no-go before building)

| ID | Model | Task | Deliverable | Acceptance |
|---|---|---|---|---|
| T0.1 | Haiku | Write `benchmarks/zarr/survey_stores.py`. It lists the public stores (ARCO-ERA5 `ar/` and `co/`, WeatherBench2 `gs://weatherbench2/datasets/...`, and others found), reads their consolidated metadata over HTTPS, and tabulates zarr_format, shape, chunks, dtype, compressor, filters, dims, coordinate type (1-D/2-D) and the blosc block size (from one chunk header via a range request) | `docs/plans/zarr_stores.md` table, ≥ 10 stores | The script reruns cleanly; no data downloaded beyond headers |
| T0.2 | Sonnet | **Block-range spike** in a scratch venv (python-blosc2, plus xarray/zarr for comparison; not project deps). Read 2 m temperature at 100 points × 7 days hourly from ARCO two ways: (a) header + needed blocks via range requests, decompressing blocks with `blosc2` getitem; (b) xarray `open_zarr` + `.sel`/`isel`. Compare values bit for bit, bytes downloaded, requests and wall time. Repeat for `temperature` at 3 levels | A short report with numbers | Bit-identical values. A go/no-go for T2.6 |
| T0.3 | Sonnet | **Library evaluation** with real builds. Try TensorStore (CMake) and libzarr: does each build in manylinux_2_28 and macOS, at what time and size? Do their codecs and stores cover ARCO and WeatherBench2? Read zarrs_ffi's current API. Benchmark TensorStore's Python package on the T0.2 scenarios as the reference | A recommendation doc (confirm or overturn §2) | Each option scored on the §2 columns with evidence |
| T0.4 | Sonnet | Decide the dependency approach: c-blosc2 + zstd + zlib + vendored nlohmann/json, built by the deps script into the wheel. Prototype the build in cibuildwheel on one Linux and one macOS runner | A CI run link and the wheel size delta | Wheels import and decode a blosc and a zstd chunk on both |

Decision point after Phase 0: **show the user the T0.2 and T0.3 numbers before Phase 2.**

### Phase 1: common abstraction (GRIB only, no Zarr yet)

| ID | Model | Task | Acceptance |
|---|---|---|---|
| T1.1 | Sonnet | Add `gribtoarrow/_api.py` with the `Field` and `FieldReader` protocols (§4) and a `_BaseReader` holding the generic `map`/`to_table`/`to_parquet`/`where`/conversions. Refactor `GribReader` onto it with no behaviour change. Add the `Field` properties to `GribMessage`. Implement `where(**selection)` for GRIB by key, before decoding | All existing tests pass unchanged. New tests for `where` and the properties. ty confirms `GribReader` satisfies `FieldReader` |
| T1.2 | Haiku | `gribtoarrow.open()` dispatcher with the §4 rules, where Zarr raises `NotImplementedError("Zarr support is coming")`. Fixtures: a tiny `.zarr` directory with only metadata files, GRIB bytes, a fake `.idx` URL via `tests/rangeserver.py` | Tests for each rule, plus an explicit `format=` override |
| T1.3 | Sonnet | Make `src/kdtree.hpp` and the nearest/in-domain logic grid-agnostic. Expose `_core.NearestIndex(lats, lons, radius)` with `query(lat, lon) -> (index, distance)` over Arrow arrays, releasing the GIL. GRIB keeps using it internally | GRIB results bit-identical (the existing kd-tree vs eccodes tests). New unit tests for the standalone index |
| T1.4 | Haiku | README "One API for GRIB and Zarr" section (GRIB part only), docstrings, `__all__` | ty and ruff clean |

### Phase 2: Zarr reader

| ID | Model | Task | Acceptance |
|---|---|---|---|
| T2.1 | Sonnet | Add c-blosc2, zstd and zlib to `scripts/build_eccodes.sh` (or a new `scripts/build_deps.sh`; update the CI cache keys), plus CMake `find_package` and the vendored nlohmann/json under `third_party/` with its licence | Every wheel job is green. Wheel size delta reported |
| T2.2 | Sonnet | C++ `src/zarr/`: the metadata model (v2 `.zarray`/`.zattrs`/`.zmetadata`, v3 `zarr.json` incl. consolidated) and the codec pipeline. v2 covers compressor + filters (blosc, zstd, zlib/gzip; fixedscaleoffset/delta if found in T0.1). v3 covers bytes (endian), transpose, blosc, zstd, gzip, crc32c and sharding_indexed. `decode_chunk(bytes) -> Arrow buffer` and `decode_items(block_fetcher, item_indexes)`, both releasing the GIL | Fixtures generated with zarr-python in a scratch env, committed (< 1 MB total), one per codec combination, v2 and v3. Bit-identical to zarr-python |
| T2.3 | Haiku | Fixture generator script `tests/zarr/make_fixtures.py` (run once in a scratch env, outputs committed), for T2.2 and T2.4: regular and curvilinear grids, descending latitude, 0..360 and -180..180 longitudes, NaN fill, int16 with scale_factor/add_offset, CF time units | Reproducible. Documented how to regenerate |
| T2.4 | Sonnet | I/O layer `gribtoarrow/_stores.py`: a `Store` protocol (`get`, `get_range`, `get_many`), with `LocalStore`, `HttpStore` (reusing the `_remote` range fetcher, thread pool and retries) and an anonymous `gs://`/`s3://` → HTTPS mapping. Optional `ObstoreStore`/`FsspecStore` when installed | Tests against `tests/rangeserver.py`. No new required dependencies |
| T2.5 | Sonnet | `ZarrReader` (`gribtoarrow/_zarr.py`): opens a group or array via consolidated metadata, CF decoding (dims; 1-D/2-D lat/lon; time units; level; scale/offset; fill → null), `where`/`sel` selection, field enumeration over the non-spatial dims, a lazy `ZarrField` (implementing `Field`) and a byte-bounded LRU chunk cache (an ARCO 3-D chunk holds all 37 levels) | Equivalence with xarray on fixtures: same fields, bit-identical values and coordinates, same decoded times |
| T2.6 | Sonnet | Locations on Zarr. Regular grids use O(1) nearest-index arithmetic (descending lat, both longitude conventions, the seam), curvilinear grids use `NearestIndex` from T1.3. Same in-domain rule, distance (CF earth radius, or 6371.229 km) and output schema as GRIB `get_data_with_locations` | Matches brute-force nearest on fixtures. The schema is identical to GRIB's |
| T2.7 | Sonnet | **Block-range fast path** (if T0.2 is go). `ZarrReader.extract_points(locations, variables, time=..., level=...)`, which also backs `with_locations` iteration when it's cheaper. It caches chunk headers, maps points to blosc blocks, merges adjacent block ranges, fetches concurrently, decompresses only the needed blocks in C++ and gathers into Arrow. It falls back to whole chunks for non-blosc codecs, shuffle modes it can't split, or when more than about 50% of the blocks are needed | Bit-identical to the whole-chunk path on fixtures and on a network-marked ARCO sample. Bytes counted in tests via the store |
| T2.9 | Sonnet | **Zarr v3 sharding partial reads.** Read the shard index (crc32c-checked) with one range request, then fetch only the inner chunks that hold the requested points: the native v3 analogue of T2.7. Combine with T2.7 when inner chunks are blosc | Bit-identical to whole-shard reads on fixtures and on a network-marked real sharded store found by T0.1 |
| T2.8 | Haiku | Wire `map`/`to_table`/`to_parquet` for `ZarrReader` through `_BaseReader`, flip `open()` to return `ZarrReader`, and update `_core.pyi` | Round-trip tests: `open(zarr).to_table()` equals the per-field concat |

### Phase 3: verification, benchmarks, docs

| ID | Model | Task | Acceptance |
|---|---|---|---|
| T3.1 | Sonnet | Network-marked equivalence tests against ARCO: 2 variables × 3 hours × 2 levels, gribtoarrow vs xarray, bit-identical | Pass with `-m network` |
| T3.2 | Sonnet | `benchmarks/zarr/`, with tools: gribtoarrow, xarray + zarr-python 3 (+ Dask threads), TensorStore Python (reference), optionally zarrs-python. Scenarios: (a) 1 global field; (b) 24 h × 5 variables → Parquet; (c) **1,000 points × 1 year hourly 2 m temperature**; (d) 10 points × 37 levels × 30 days temperature; (e) the same on a local copy of a subset, to separate the network. Measure wall time, bytes, requests and peak RSS; median of 3; record bandwidth; same equivalence checks as the GRIB benchmarks | A `RESULTS.md` section. Claims limited to the data |
| T3.3 | Haiku | README "Reading Zarr" with examples (ARCO 2 m temperature at points, `open()` over both formats), the comparison table vs xarray, and "What changed" | ty and ruff clean. Examples run (network-marked doctest or script) |

### Phase 4 (optional, after T3.2)

| ID | Model | Task |
|---|---|---|
| T4.1 | Sonnet | A TensorStore backend behind `Store`/decoder, if T0.3 and T3.2 show it wins on bulk reads |
| T4.2 | Sonnet | (moved into Phase 2 as T2.9 by decision 1) |
| T4.3 | Sonnet | Kerchunk/VirtualiZarr reference files as input. This would let `open()` read GRIB archives described as virtual Zarr, with our own GRIB decoder |

## 6. Dependencies and order

`T0.1, T0.2, T0.3` run in parallel, then T0.4, then **user decision** → `T1.1 → (T1.2, T1.3, T1.4)` →
`T2.1 → T2.2 (+T2.3) → T2.4 → T2.5 → (T2.6, T2.7, T2.9) → T2.8` → `T3.1, T3.2 → T3.3`.

Phase 1 can start before the Phase 0 decision. It only touches GRIB and is useful on its own.

## 7. Decisions (user, 2026-12-06)
1. **Sources: all of them.** ARCO-ERA5, WeatherBench2, ECMWF's own ARCO/Zarr copies, NOAA HRRR Zarr, and anything similar the
   survey finds. So the reader must cover Zarr v2 **and** v3, including `sharding_indexed`. T4.2 (sharded partial reads) moves
   into Phase 2, and the codec set is whatever T0.1 finds across those stores. Sources that need credentials are noted, and
   access is via the user's own environment and credentials (no credentials in the repo or tests).
2. **Reading only.** Writing Zarr is out of scope.
3. **+1–2 MB of native dependencies in the wheels is acceptable** (c-blosc2, zstd, zlib, plus whatever the codec survey requires).
4. **Keep the name `gribtoarrow`** for now, with `gribtoarrow.open()` as the format-neutral entry point.
