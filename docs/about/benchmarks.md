# Benchmarks

## Performance at a glance

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/benchmarks/results/readme_speedup_dark.png">
  <img alt="How many times faster gribtoarrow is than xarray + cfgrib: opening and reading metadata 3.2x to 227x, full decode to Parquet 3.9x to 96x, 100,000 locations to Parquet 8.0x to 94x, on GFS, HRRR, a multi-grid file and a mixed regular + Lambert file" src="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/benchmarks/results/readme_speedup.png">
</picture>

Measured on NOAA GFS (0.25°, 1 million points) and HRRR (Lambert, 1.9 million points), plus a file with 5 grids mixing GRIB1
and GRIB2 and one interleaving regular and Lambert grids:

- **Against xarray + cfgrib:** opening and reading metadata is **3–227x** faster, a full decode to Parquet **3.9–96x** and the
    values at 100,000 locations **8.0–94x** (`to_parquet` on 8 threads against xarray's fastest configuration). There is no index or hypercube to build first.
- **Against eccodes-python:** the same decode speed (both are bound by eccodes), and **111–294x** faster at 100,000 locations
    and on Lambert grids, thanks to a cached k-d tree per grid.
- **Memory:** **3–15x less** than xarray at 100,000 locations in one process. Messages stream, so peak memory is the decoded
    field times the messages in flight: it grows with the workers. On 8 threads a full decode took 1.5–4.4x less than xarray. For
    locations no field is held, only the values asked for: 0.4–0.5 GB on 8 threads.
- **Parallel:** `to_parquet` on 8 threads decodes to Parquet **4.9–9.7x** faster than a sequential loop with one
    `ParquetWriter`, into one file or several, with no global lock.
- **Correct:** values are bit-identical to eccodes on about 180 million points, and no message is dropped, merged or invented
    (cfgrib dropped 5–15 per file).

Method, every table and the cases where gribtoarrow is *not* faster are in [Benchmarks](#benchmarks).

## Benchmarks

gribtoarrow was compared with eccodes-python (the official ECMWF bindings) and xarray + cfgrib on high resolution NOAA data:

- **GFS:** 0.25°, 1 million points, 154 messages.
- **HRRR:** Lambert conformal, 1.9 million points, 170 messages.
- **Multi-grid:** a derived file with 714 messages on 5 different US and European grids, mixing GRIB1 and GRIB2.
- **Mixed:** a derived file that interleaves regular lat/lon and Lambert messages.

Every result was checked at grid point level against eccodes and against a brute force nearest neighbour search, because
xarray aggregates messages into hypercubes. gribtoarrow's decoded values are bit identical to eccodes-python on about
180 million values, and it picks the same nearest grid point on about 64 million (message, location) rows.

Setup:

- Apple M2 Pro, warm OS cache, all three tools on libeccodes 2.41.
- Median of 3 runs, each in a fresh process.
- Times are for the whole process, including writing Parquet.

The full report, with methodology, equivalence checks and the issues found, is in
[benchmarks/RESULTS.md](https://github.com/hugopendlebury/gribtoarrow/blob/main/benchmarks/RESULTS.md).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/benchmarks/results/readme_memory_dark.png">
  <img alt="Peak memory in one process: gribtoarrow 178 to 633 MB against 238 MB to 5.3 GB for xarray + cfgrib" src="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/benchmarks/results/readme_memory.png">
</picture>

### Nearest grid point for N locations, all messages, to Parquet (seconds / peak memory)

| file | N | gribtoarrow | eccodes-python ¹ | xarray + cfgrib ² |
|---|---|---|---|---|
| GFS 0.25° | 1,000 | **1.2 s** / 143 MB | 7.8 s / 146 MB | 3.7 s / 488 MB |
| GFS 0.25° | 100,000 | **5.6 s** / 230 MB | 620 s / 224 MB | 10.7 s / 1,154 MB |
| HRRR Lambert | 1,000 | **2.1 s** / 325 MB | 317 s / 303 MB | 22.4 s / 1,392 MB |
| HRRR Lambert | 100,000 | **7.5 s** / 425 MB | > 8 h (estimate) | 42.9 s / 1,702 MB |
| multi-grid GRIB1 + GRIB2 | 100,000 | **9.8 s** / 240 MB | 12.6 s / 225 MB | 34.7 s / 745 MB |
| regular + Lambert mixed | 1,000 | **1.2 s** / 290 MB | 339 s / 267 MB | 112 s / 5,543 MB |
| regular + Lambert mixed | 100,000 | **2.0 s** / 350 MB | not run | 115 s / 5,310 MB |

¹ Hand-written loop that builds eccodes' nearest index once per grid and reuses it; the simple one-call-per-message loop is far slower.
² `xr.open_dataset(engine="cfgrib")` + `.sel(method="nearest")`; HRRR uses a KD-tree over its 2-D coordinates.

The gribtoarrow column is from 1 January 2027 and the others from 6 December, on the same machine. All write with one
`ParquetWriter`; `to_parquet(max_workers=1)` takes about half as long for the 100,000 locations (GFS 2.4 s, HRRR 3.2 s, multi-grid 3.1 s).

### Full decode and other scenarios

| scenario | gribtoarrow | eccodes-python | xarray + cfgrib |
|---|---|---|---|
| Scan all message metadata, HRRR | **0.78 s** | 0.77 s | 19.0 s |
| Scan all message metadata, mixed | **0.49 s** | 0.48 s | 111 s / 5 GB |
| Decode HRRR (49.5 M rows) to Parquet | **11.4 s** / 633 MB | 13.1 s / 594 MB | 28.4 s / 1,581 MB |
| Decode multi-grid (27.8 M rows) to Parquet | **6.3 s** / 178 MB | 6.5 s / 175 MB | 26.8 s / 238 MB |
| One parameter (2 m temperature) from HRRR | **1.1 s** | 1.1 s | 19.4 s |

### Decoding without eccodes

Values stored with simple packing (`packingType` `grid_simple`, GRIB1 and GRIB2, with or without a bitmap) are decoded by
gribtoarrow itself (`src/fastdecode.cpp`), with the same bits as eccodes. (On Windows eccodes gets
some values of 27, 29, 30 and 31 bits wrong, as its integers have 32 bits there; gribtoarrow does not.) At locations and in shapes, complex packing
(`grid_complex`, `grid_complex_spatial_differencing`, with or without a bitmap) and constant GRIB2 fields are read too, without
ever holding the whole field: only the values asked for are kept, which saves two arrays of the size of the grid in every worker. eccodes decodes
everything else. There is nothing to switch on. **How much it saves depends on the packing of the file**, which `info` shows:

```console
$ gribtoarrow info forecast.grib2 --key packingType --key bitsPerValue --key bitmapPresent
```

With the ecCodes tools installed, `grib_ls -p packingType,bitsPerValue,bitmapPresent forecast.grib2` gives the same.

The same calls with the decoder off and on (one thread, best of 7, Apple M2 Pro, eccodes 2.41; a speed-up is the time off divided by the time on):

| file | packing | `get_data()` | 1,000 locations |
|---|---|---:|---:|
| synthetic, 20 global 0.25° fields | simple, 16 bit, bitmap | 1.95x | 5.2x |
| synthetic, 20 global 0.25° fields | simple, 12 bit | 1.35x | 3.4x |
| synthetic, 20 global 0.25° fields | simple, 16 bit | 1.09x | 1.8x |
| synthetic, 20 global 0.25° fields | simple, 24 bit | 1.08x | 1.9x |
| multi-grid (GRIB1 + GRIB2) | simple | 1.14x | 1.07x |
| regular + Lambert mixed | half simple, half complex | 1.02x | 2.1x |
| HRRR | almost all complex | 1.01x | 2.4x |
| GFS 0.25° | complex | 1.00x | 4.1x |

- **No gain:** whole fields with complex packing (GFS and HRRR as NOAA publishes them), and CCSDS (ECMWF open data), JPEG 2000 and PNG.
    Whole constant fields, complex packing with missing values of its own (instead of a bitmap), `nearest="valid"` and several neighbours, more than 32 bits per value, several fields in one message and GRIB1 messages over 8 MiB also stay with eccodes.
- **The first message of each grid** gets its values from eccodes with the coordinates, so `get_data()` on a file with one
    message per grid gains nothing. Locations gain from the first message on.
- These are whole calls. Opening the message, the coordinates, building the Arrow columns and writing Parquet take the same time
    as before, so the gain of a whole export is smaller.

`python benchmarks/bench_fast_decode.py FILE...` measures your own files.

### How much faster?

| compared with | locations (nearest point) | full decode / metadata |
|---|---|---|
| xarray + cfgrib | **1.9x** (GFS) to **57x** (mixed grids) faster at 100,000 locations, using **3–15x less memory** (one process) | **2.5–10x** faster decoding and **24–226x** faster metadata scans; cfgrib must index the whole file first |
| eccodes-python (index reused) | **6.6x** faster at 1,000 GFS locations, **111x** at 100,000 and **152–294x** on Lambert grids | the same speed (±15 %); both are bound by eccodes decoding and the Parquet write |

These ratios are for the whole process. At 100,000 locations, writing Parquet takes a little over half of gribtoarrow's time.
Excluding the write, GFS extraction takes 2.3 s with gribtoarrow and 617 s with eccodes-python.

Where gribtoarrow is not faster:

- At 10 locations on GFS, eccodes-python with a reused index is level (1.6 s each).
- On the small multi-grid crops, the hand-written eccodes-python loop is about 10 % faster at 10 and 1,000 locations.
- Peak memory is within a few percent of eccodes-python. Most of the memory is the decoded field, which both tools hold.

The benchmarks also found that cfgrib silently drops messages that share the same keys:

- 5 precipitation messages on GFS, and 12 on HRRR.
- On the mixed file, it invents 15 all-NaN messages.

`sel(method="nearest")` also picks the wrong point near longitude 0 on 0..360 grids. gribtoarrow returns exactly one result for
each message in the file.

### xarray `chunks=`: what it does and doesn't do

xarray + cfgrib opens GRIB lazily, and `chunks=` turns the arrays into Dask arrays. It's often used to keep memory down. What
it does, measured on the same files (single runs; all outputs bit-identical to xarray without chunks):

| `chunks=` | What a chunk is | Effect |
|---|---|---|
| none (default) | no Dask; arrays load lazily, one `.load()` at a time | A loop over messages already streams: GFS full decode peaks at 510 MB. A `.sel(...).load()` over a whole variable loads all of it: 1.2 GB for 100,000 points on GFS. |
| one message per chunk, e.g. `{"step": 1, "isobaricInhPa": 1}` (non-spatial dims 1, lat/lon whole) | one GRIB message | **The useful form.** About 2 ms of overhead per chunk. Points on GFS drop from 1.2 GB to **416 MB** (multi-grid: 764 → 354 MB) at the same or slightly better speed. No change for a streaming decode loop (523 MB). |
| `{}` | cfgrib has no preferred chunks, so **one chunk per whole variable** | Each message read decodes the whole variable again: GFS full decode **25.1 s instead of 11.5 s**, +300 MB. It failed on the mixed file. |
| `1` | size 1 in **every** dimension, lat/lon included: one chunk per grid point per message | 155 million chunks for GFS and 301 million for HRRR. Building and running that graph extrapolates to about 20 days. Never use this form. |

The trade-offs:

- **Memory only drops if the computation streams.** That means a loop over messages, `delayed` per message, `map_blocks`, or
    writing per partition. `ds.to_dataframe()` on a chunked dataset still materialises everything: 4.6 GB on GFS, 4.4 GB on HRRR.
- **Chunks are what let Dask run in parallel, but cfgrib's global eccodes lock means reads still happen one at a time.**
    Threads gave 3–9 % on points and nothing on the decode loop. Dask processes avoid the lock, but they pickle chunks between
    processes and each holds its own copy. With 4 processes, GFS decode was slower (17.4 s vs 11.6 s) and bigger (1.2 vs 0.5 GB).
- **Nothing reduces the cost of opening.** The cfgrib index and hypercube building takes 1.7 s on GFS, 19–24 s on HRRR and
    110–124 s with 6.6–8.5 GB on the mixed file, whatever the chunks. On HRRR it builds 121 datasets with 242 two-dimensional
    coordinate arrays and then merges them.

gribtoarrow doesn't need any of this:

- A reader opens in about 0.1 s and builds no index.
- A loop holds one message at a time; `map` holds at most `prefetch` messages (2 × workers by default).
- Decoding runs in parallel without a global lock.
