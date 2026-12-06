# Zarr library evaluation (T0.3)

Status: evidence gathered 2026-12-06 on macOS arm64 (Apple clang 21, CMake 3.28, 10 cores). Companion to
`docs/plans/zarr.md` §2 and §7. Test programs are in `benchmarks/zarr/libeval/`. Timings that touch the network
are indicative only (another agent may have been using the same link).

## Verdict

**Confirm §2: build our own minimal reader on c-blosc2 + zstd + zlib + nlohmann/json, with I/O in Python.**
Two refinements:

1. **libzarr is much better than §2 assumed** (1.0, conformance-tested v2/v3/sharding, MIT, 10 kLOC header-only, built
   in 3 s). It is not a drop-in, but it is a good *test oracle* and a source of reusable metadata/sharding code
   (see "What T0.4 and T2.2 should do").
2. **Real stores are simple.** Every v2 array we probed (ARCO ar/co, WeatherBench2 at two resolutions, NOAA HRRR) is
   `blosc` lz4, byte shuffle, no filters, little-endian float32/16 or int64. The v3 store we probed
   (dynamical.org GFS) is `sharding_indexed` with inner `bytes` + `blosc`, index `bytes` + `crc32c`. The codec set we
   must cover is small: blosc, zstd, gzip/zlib, crc32c, bytes, transpose, sharding_indexed.

The deciding factor is the one nobody else offers: **sub-chunk (blosc block) partial decoding with caller-supplied
bytes**. It was verified here with c-blosc2 on a real ARCO chunk (below). TensorStore, zarrs and libzarr all decode
whole chunks; none can take a "header + one block" buffer.

## Scored table

Scores are 0 (none) to 3 (excellent) per column, judged for *our* use (read-only, Python-supplied byte ranges,
Arrow output, wheels for manylinux_2_28 x86_64/aarch64 and macOS arm64/x86_64). "Total" is the sum of the seven
columns (max 21).

| Option | Lang / licence | v2 / v3 / sharding | Codecs (needed: blosc, zstd, gzip, crc32c) | Partial reads | Custom byte supply / cloud I/O | Wheel / build impact | Maturity | Total |
|---|---|---|---|---|---|---|---|---|
| **Own reader on c-blosc2** | C++17; c-blosc2 BSD-3, zstd BSD, zlib, nlohmann MIT. Score 3 | v2 now, v3 + sharding: we write it (~1.5 kLOC; libzarr/zarrs as references). Score 2 | blosc (v1 and v2 frames), zstd, zlib/gzip, crc32c (15 lines). Score 3 | **Blosc-block level, verified** (see §4). Score 3 | By construction: Python fetches ranges, C++ gets bytes. Score 3 | +0.5 to 1.2 MB, builds in 5 to 45 s. Score 3 | Our code, so unproven until tested; c-blosc2 itself is mature (Blosc project). Score 1 | **18** |
| **TensorStore C++** | C++20; Apache-2.0. Score 3 | v2 yes, v3 yes, sharding yes (verified on fixtures). v2 `filters` rejected. Score 3 | blosc, zstd, zlib, bzip2 (v2); bytes, transpose, gzip, blosc, zstd, crc32c, sharding_indexed (v3). Score 3 | Whole inner chunk; sharding gives partial reads at inner-chunk granularity; no blosc-block reads. Score 1 | Built-in file/HTTP/GCS/S3 kvstores; not a "give me these bytes" API (custom kvstore means C++ driver code). Score 1 | Very heavy: 42 fetched deps, 1 GB scratch tree, 9.9 MB stripped for a minimal reader (47 MB Python wheel .so), C++20, own openssl/curl/abseil/protobuf. Score 0 | Google, widely used; CMake path is documented but marked "work in progress" in `CMakeLists.txt`. Score 3 | **14** |
| **libzarr** (kharchenkolab) | C++17 header-only; MIT. Score 3 | v2 yes, v3 yes, sharding yes incl. nested (verified). Score 3 | blosc (via **c-blosc 1**), zstd, gzip, crc32c, bytes, transpose; v2 filters: only `shuffle` (all others rejected). Score 2 | Whole chunk; byte-range reads only for uncompressed layouts; sharded inner-chunk range reads work (verified: 50 range reads for 48 chunks). No blosc-block reads. Score 1 | Synchronous `Store` (`read`, `read_range`, `read_many`); good seam, but it pulls bytes itself, so we would need Python callbacks under the GIL or a two-pass plan. Score 2 | Tiny: 417 KB test binary (296 KB stripped) incl. c-blosc1 + zstd. But needs c-blosc 1, which clashes with c-blosc2 symbols if both are linked. Score 2 | 1.0.0 released 2026-07-08, repo created 2026-07-05, 59 commits, one author, 1 star, no issues listed, 102 test cases, conformance vs zarr-python in both directions, metadata survey over 12 public stores incl. ARCO and WeatherBench2. Score 1 | **14** |
| **zarrs + zarrs_ffi** | Rust; MIT or Apache-2.0. Score 3 | v2 yes, v3 yes, sharding yes. Score 3 | Full (blosc, zstd, gzip, crc32c, bz2, zfp, ...). Score 3 | FFI: `RetrieveSubset`, `RetrieveSubsetSharded`, `RetrieveSubChunk` + shard-index cache. Core crate blosc decoder: `partial_decode: false` ("needs coalescing ... use a cache for now"). Score 2 | **FFI exposes `zarrsCreateStorageFilesystem` only**: no custom store, no HTTP. Rust-side `ReadableStorageTraits` exists, but not through the C API. Score 0 | Rust toolchain (MSRV 1.91) in cibuildwheel; release build 32 s here; 5.9 MB stripped dylib (6 MB) + 44 MB `.a`. Score 1 | zarrs is active and well tested; the FFI is 1.1 kLOC at 0.10.1, README: "only a small subset of the zarrs API". Score 2 | **14** |
| z5 | C++ header-only; MIT | v2 + N5 only | blosc, zlib, ... | no | no | light | not maintained for v3 | not tested; fails the v3 requirement |
| xtensor-zarr | C++ | v3 draft only | | | | | stale | not tested; fails |
| tensorstore Python wheel (reference only) | n/a | n/a | n/a | n/a | HTTP/GCS | 47 MB `.so` | n/a | benchmark reference |

Reading the scores: TensorStore, libzarr and zarrs tie at 14, but for different reasons, and none removes the need
for our own partial-read path. The own reader wins on the two columns that matter for the project's headline
(partial reads and byte supply) and on build impact; its weakness (maturity) is mitigated by libzarr and
zarr-python/TensorStore acting as oracles for bit-identical tests (T2.2 acceptance already requires this).

## 1. TensorStore C++ (real build)

Build recipe that worked (`add_subdirectory` fails; the **FetchContent** form from `docs/installation.rst` is
required, because the Bazel-to-CMake step records absolute repo paths and trips on `/tmp` vs `/private/tmp`
symlinks, so the source and build dirs must be outside symlinked paths):

```cmake
include(FetchContent)
FetchContent_Declare(tensorstore SOURCE_DIR /path/to/tensorstore)   # or URL + hash
FetchContent_MakeAvailable(tensorstore)
add_executable(ts_read ts_read.cc)                                  # benchmarks/zarr/libeval/ts_read.cc
target_link_libraries(ts_read PRIVATE tensorstore::tensorstore tensorstore::driver_zarr_driver
  tensorstore::driver_zarr3_driver tensorstore::driver_zarr_blosc_compressor ...zstd/zlib... 
  tensorstore::driver_zarr3_codec_{blosc,bytes,crc32c,gzip,sharding_indexed,transpose,zstd}
  tensorstore::kvstore_file tensorstore::kvstore_http ...index_space/array/open/spec/util_status...)
```

Gotchas found: linking `*_resource` targets is not enough (drivers must be linked as `kvstore_file`/`kvstore_http`,
or `"file" is not a registered KvStore driver`); `tensorstore::all_drivers` would pull avif/jpeg/tiff/neuroglancer;
Python 3.11+, NASM and `patch` are required on the build machine.

| Metric | Value |
|---|---|
| Configure (incl. FetchContent downloads) | ~100 s configure + 12 s generate first time (`ts_configure.log`), 31 s for each re-configure after adding targets |
| Fetched dependency sources | **42** (absl, aom, avif, aws-c-*, blosc, brotli, bzip2, c-ares, curl, dav1d, grpc, jpeg, lz4, nghttp2, openssl, protobuf, re2, riegeli, snappy, tiff, webp, zlib, zstd, ...); `_deps` = 1.0 GB, whole build tree 1.1 GB |
| Compile of the minimal reader | ~71 s wall for the first 730 steps (482 s CPU, `-j8`), then 30 s for the kvstore/driver targets: **about 4 min end to end** on 10 cores (not counting the failed first link) |
| Static libs in the link line | 294 `.a`, 19.3 MB |
| Resulting binary (zarr v2 + v3, file + http, blosc/zstd/gzip/bzip2/crc32c/sharding) | 14.0 MB, **9.9 MB stripped** |
| Python wheel for comparison | `_tensorstore.cpython-311-darwin.so` is 47.5 MB |
| Correctness | `ts_read` on the v2 blosc fixture and on the v3 sharded fixture: sum 13571.7 = numpy 13571.72 |
| Live ARCO over HTTPS from the C++ binary | opened `2m_temperature` (rank 3, float32) and read 24 hours in 1.2 s (NaN: those hours predate ERA5, only connectivity checked) |
| Coverage of target stores | v2 blosc/lz4/shuffle (ARCO, WeatherBench2, HRRR): yes. v3 sharded bytes+blosc (dynamical.org): codecs yes. v2 `filters`: **not supported** (`metadata.cc`: "filters are not supported"). |

manylinux_2_28 feasibility (from docs and CI, no docker build): TensorStore itself publishes manylinux_2_28 x86_64 and
aarch64 wheels with cibuildwheel (`tools/ci/cibuildwheel.py` sets `CIBW_MANYLINUX_*_IMAGE=manylinux_2_28`), but through
Bazel, with GCC 12+ / Clang 16+ required, C++20, and a pre-warmed cache. The CMake route is documented
(`docs/installation.rst`) but `CMakeLists.txt` still says "very much a work in progress; not yet expected to build".
For us it would mean C++20 for that part, statically linked abseil/protobuf/openssl/curl, 10+ MB per wheel and
minutes-to-tens-of-minutes extra CI per platform, qemu aarch64 being the worst case. That is well beyond the "+1-2 MB"
budget in §7 decision 3. **Not recommended as a dependency; keep as reference benchmark** (and as the oracle for the
fixtures' bit-for-bit checks: TensorStore Python is installable).

### Reference benchmark (item 5)

`benchmarks/zarr/libeval/ts_arco_points.py`, `tensorstore` Python wheel, ARCO-ERA5
`full_37-1h-0p25deg-chunk-1.zarr-v3/2m_temperature` (Zarr v2, consolidated), 100 random grid points x 24 hours
(from 2020-01-01), one vectorised `store.vindex[...]` read:

| Run | Wall time | Chunks fetched | Compressed bytes |
|---|---|---|---|
| 1 | 22.4 s | 24 whole chunks | ~56 MB (24 x 2.34 MB, one GET each plus `.zarray`) |
| 2 | 18.5 s | same | same |
| Full 24 h fields into numpy, then index (`ts2.py`) | 25.1 s | same | same, 99.7 MB decoded |

Checksum equals across approaches (667781.4375). The link was slow (a single 2.34 MB chunk took 3.9 s with curl, about
0.6 MB/s, so these are bandwidth-bound and *indicative only*). The bytes and requests are inferred from the chunk
layout, not measured at the socket. What it shows: TensorStore reads whole chunks, 56 MB for what is 2.4 kB of
answer; the block-range approach (§4) needs about 24 x (48 B header + one ~0.3 MB block), around 7 MB, roughly 8x less.

## 2. libzarr

Cloned `kharchenkolab/libzarr` (HEAD 18e538c, 2026-07-08, v1.0.0). Read `docs/SPEC.md`, `store.hpp`, `array.hpp`.

- **Maturity:** repo created 2026-07-05, 59 commits by one author in about 3 days, 1 star, no issues listed. But unusually
  disciplined: frozen API with `docs/API.md` checked in CI, `docs/COMPATIBILITY.md`, fuzzers (metadata, ZIP, shard
  index), 102 `TEST_CASE`s, conformance tool against zarr-python in both directions, and a metadata survey
  (`tests/wild/SURVEY.md`) covering ARCO-ERA5 v2 and v3, WeatherBench2, CMIP6, with 469 arrays probed, 0 rejected.
- **Coverage:** v2 + v3 (3.1), consolidated `.zmetadata`, `sharding_indexed` incl. nested, v3 codecs bytes, transpose,
  gzip, blosc, crc32c, zstd; v2 compressors blosc, zstd, zlib; **v2 filters: only `shuffle`** (everything else, such as
  `delta` or `fixedscaleoffset`, is "rejected by name"); string/datetime/structured dtypes rejected. Fine for the
  stores probed, but a hard stop for scale/offset-packed data in v2.
- **Partial reads:** `read_chunk_range` is only for uncompressed, untransposed chunks. Sharding is implemented as a
  `Store` adapter, so inner chunks come via `read_range` (index cached in a 16-entry LRU). No blosc-block reads;
  `codecs_blosc.hpp` is 66 lines using c-blosc **1** (`blosc_decompress_ctx`, `blosc_cbuffer_validate`).
- **Tried:** `benchmarks/zarr/libeval/libzarr_read.cpp` with a counting `Store` over `FilesystemStore`.
  Compile 3.0 s (`-O2`, `-DLIBZARR_HAS_BLOSC -DLIBZARR_HAS_ZSTD`, Homebrew c-blosc 1.21.7 + zstd); binary 417 KB
  (296 KB stripped). Read `arr[0:48, 50, 100]`:

  | Fixture | Result | Store operations |
  |---|---|---|
  | v2, blosc lz4 shuffle, chunks `[1,73,144]` | sum 13571.7 (numpy 13571.72) | 51 full reads (48 chunks + metadata), 1.49 MB |
  | v3 sharded `[24,73,144]` shards, `[1,73,144]` inner, zstd, crc32c | sum 13571.7 | 1 full read + 50 range reads (2 shard indexes + 48 inner chunks), 1.63 MB |

- **Fit:** the `Store` interface is a clean seam, and `read_many` is "still synchronous", so a Python-supplied backend
  means either re-entering Python from C++ (GIL re-acquire per range) or pre-fetching. Our two-phase design (plan which
  ranges are needed, fetch concurrently in Python, decode GIL-free) does not map onto it without a fork. c-blosc 1 vs
  c-blosc2 is another snag: both export the same `blosc_*` names, so we could not link libzarr's blosc codec and
  c-blosc2 together; it would need patching to the blosc2 API (the file is 66 lines).
- **Licence/risk:** MIT, no ABI issues (header-only). Risk is bus factor and age, not quality.

## 3. zarrs / zarrs_ffi

Cloned `zarrs_ffi` 0.10.1 (2026-08-27; depends on `zarrs` 0.23.14, MSRV 1.91), read `src/*.rs`, built it.

- **C API surface (1.1 kLOC Rust):** `zarrsCreateStorageFilesystem`, `zarrsOpenArrayRW`, metadata getters,
  `zarrsArrayRetrieveChunk`, **`zarrsArrayRetrieveSubset`**, shard helpers (`zarrsArrayGetSubChunkGridShape`,
  `zarrsArrayRetrieveSubChunk`, **`zarrsArrayRetrieveSubsetSharded`**, `zarrsCreateShardIndexCache`), and store/write
  functions. Subset retrieval and v3 sharding are exposed.
- **Custom stores: not exposed.** The only storage constructor is `zarrsCreateStorageFilesystem`; `ZarrsStorageEnum`
  only wraps zarrs' Rust storage traits. There is no HTTP, no object store, no callback store. Supplying
  Python-fetched bytes would need us to add a callback-backed `ReadableStorageTraits` implementation to the FFI crate
  (Rust + C ABI + GIL handling), i.e. forking it.
- **Partial decoding in the core crate:** the blosc codec declares `partial_decode: false` with the comment "the blosc
  codec technically supports partial decoding, but it needs coalescing to be efficient. So, use a cache for now".
  So zarrs reads whole blosc chunks too.
- **Build cost of Rust in cibuildwheel:** `cargo build --release` of `zarrs_ffi` took **32 s** on 10 cores (cold
  registry, default features including `blosc` via `blosc-src`, which builds c-blosc 1 with cc/cmake). Outputs:
  `libzarrs_ffi.a` 44 MB, dylib 8.9 MB (5.9 MB stripped). For wheels: install rustup in `CIBW_BEFORE_ALL_LINUX`
  (manylinux_2_28 has no Rust), pin a toolchain >= 1.91 (edition 2024), add `aarch64` (native runner or qemu),
  `cargo` registry access during the build, and a second toolchain to keep current. Linking a Rust staticlib into a
  nanobind abi3 extension is feasible but adds the Rust runtime and ~4 to 6 MB. It would also introduce a second
  c-blosc (1.x) next to any c-blosc2.
- **Verdict:** strong engine, wrong seam for us today. Revisit if `zarrs_ffi` gains a custom/callback store *and*
  blosc sub-block decoding.

## 4. c-blosc2 + zstd + zlib (own reader): measured

Built `Blosc/c-blosc2` (main, 3.9.1.dev, 2026-12-06) static, PIC, Release, tests/benchmarks/examples/plugins off.

| Config | `libblosc2.a` | Stripped test exe | Build time (4 jobs) |
|---|---|---|---|
| A: defaults (bundled lz4 + zstd + zlib-ng) | 1.74 MB | 1.19 MB (blosc2 + b2nd + lz4 + zstd + zlib-ng; arm64 NEON, an x86_64 build adds SSE2/AVX2 variants) | 46 s while TensorStore was compiling; a few seconds on an idle machine |
| B: `-DDEACTIVATE_ZLIB=ON -DPREFER_EXTERNAL_ZSTD=ON` (zstd supplied by us, no zlib-ng inside) | 0.86 MB | 0.54 MB with zstd as a dynamic lib (add our static zstd, about 0.5 MB) | 4.5 s |

Config B plus our own single static zstd and zlib (needed anyway for v3 `zstd`/`gzip` and v2 `zlib`) avoids duplicate
codec copies. Expect **about 1 to 1.5 MB added per wheel**, inside the §7 budget. Not measured: x86_64 manylinux
(SIMD variants), only arm64 here.

`benchmarks/zarr/libeval/blosc2_chunk.c`, run against a numcodecs-written fixture chunk and a **real ARCO chunk**
(`2m_temperature/1051896.0.0`: version 2, flags 0x21 = byte shuffle + lz4, typesize 4, 4,152,960 B in 8 blocks of
524,288 B, header + block-offset table = 48 B, 2,339,597 B compressed):

- `blosc2_decompress` and `blosc1_decompress` both decode the v1-format chunk, identical output. Full decode 0.99 ms.
- `blosc1_getitem` and `blosc2_getitem` return the same bytes as slices of the full decode (3 positions: start,
  middle, end).
- **Sparse-buffer getitem:** with a zeroed buffer of the compressed size holding only the header + offset table and
  *one* block, `blosc2_getitem` returns correct values for items inside that block, for every one of the 8 blocks
  (largest block 317,112 B of 2,339,597). This is exactly what a range fetch ("header", then "block k") produces, so
  **T2.7 does not need to hand-write a blosc block decoder**; `getitem` is enough, with the block start/end taken
  from the offset table (next offset, or `cbytes` for the last block).
- Speed: a single-item `getitem` costs 0.08 ms vs 0.99 ms for the full decode (about 12x less CPU).
- crc32c for v3 shard indexes: `benchmarks/zarr/libeval/crc32c_shard_index.cpp` is a 15-line table-driven
  Castagnoli implementation, matching the `crc32c("123456789") = e3069283` check value and the stored checksum of a
  zarr-python 3.1.6 shard index (388 B for 24 inner chunks: 16 B per chunk, plus 4 B checksum). No library needed;
  hardware instructions (ARMv8 CRC32C, SSE4.2) can be added later as an optimisation.

Real-store codec probe (`probe_codecs.py`, metadata only): WeatherBench2 (64x32 and 0.25 degree), ARCO `ar` and `co`
and HRRR are all `blosc` lz4 byte-shuffle, no filters; only a few coordinates are float64/int64 or uncompressed
(`none`). dynamical.org GFS is v3, `sharding_indexed` with outer shard `[1,210,726,726]`, inner `[1,105,121,121]`,
inner codecs `bytes` + `blosc`, index `bytes` + `crc32c` at the end: **blosc block partial reads inside shard inner
chunks compose**, which is the T2.9 + T2.7 combination.

## What T0.4 and T2.2 should do

1. **T0.4 dependency build:** add c-blosc2 (config B shape: `DEACTIVATE_ZLIB`, external zstd and zlib that we build
   anyway, static, PIC, `-DBUILD_PLUGINS=OFF -DBUILD_TESTS=OFF`) to `scripts/build_eccodes.sh` or a sibling script, plus
   vendored nlohmann/json. Verify on one manylinux_2_28 runner (x86_64: check SIMD dispatch under auditwheel) and one
   macOS runner, using `blosc2_chunk.c` and the fixtures as the import-time self-test. Report wheel size deltas.
2. **T2.2 reader design:** keep the plan, with three points confirmed by the evidence: (a) use `blosc2_getitem` on
   sparse buffers for block-level partial decode, with `blosc2_decompress` for whole chunks; (b) implement
   crc32c, bytes, transpose and `sharding_indexed` ourselves (small); (c) the first v2 codec set is blosc + zstd +
   zlib/gzip and no filters (T0.1 should confirm no store needs `delta`/`fixedscaleoffset`; TensorStore and libzarr
   would not read those either).
3. **Use libzarr as a development-time oracle, not a runtime dependency:** it already reads v2/v3/sharded fixtures
   bit-correctly and its `docs/SPEC.md` lists the real-world metadata quirks (numeric-string fill values, 1-element
   fill arrays, `"+Infinity"`, `"endian"` legacy codec names, `order: "F"`), which are worth copying into our
   metadata parser. Its MIT-licensed `v2.hpp`, `v3.hpp` and `sharding.hpp` are the best reference for edge cases. Also
   use zarr-python and TensorStore Python as oracles.
4. **Do not adopt TensorStore or zarrs now.** Re-evaluate zarrs only if its FFI gains a callback store plus blosc
   block decoding; re-evaluate TensorStore only as an optional Python-side backend (Phase 4, T4.1), via its wheel and
   not vendored.
5. **Fixtures:** `benchmarks/zarr/libeval/make_fixtures.py` produces one ARCO-like v2 blosc store and one v3 sharded
   zstd store (both small, generated in a scratch venv with zarr 3.1.6 and numcodecs); T2.3 can extend it.

## Reproducing

Everything lives in `benchmarks/zarr/libeval/` (no build outputs):

| File | Purpose |
|---|---|
| `make_fixtures.py OUT` | v2 blosc and v3 sharded fixtures + `expected.npy` (needs `zarr>=3`, `numcodecs`, `numpy`) |
| `ts_read.cc` | TensorStore C++ reader (CMake snippet in section 1) |
| `ts_arco_points.py` | TensorStore Python reference timing on ARCO 100 points x 24 h |
| `libzarr_read.cpp` | libzarr read with a counting store; `c++ -std=c++17 -O2 -DLIBZARR_HAS_BLOSC -DLIBZARR_HAS_ZSTD -I$LIBZARR/include -I$LIBZARR/third_party libzarr_read.cpp -lblosc -lzstd` |
| `blosc2_chunk.c` | c-blosc2 v1-chunk decode, getitem and sparse-buffer test; `cc blosc2_chunk.c -lblosc2 -lm -lpthread` |
| `crc32c_shard_index.cpp` | crc32c implementation checked against a shard index |
| `probe_codecs.py` | metadata-only codec probe of public stores |
