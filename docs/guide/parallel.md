# Parallel decoding

`GribReader.map` reads the messages one after the other in the calling thread and runs your function on them in a thread pool.
Decoding releases the GIL, so it scales with the number of cores:

```python
from gribtoarrow import GribReader

reader = GribReader("hrrr.t00z.wrfsfcf00.grib2").with_locations("stations.csv")

# results come back in file order; ordered=False yields them as they finish
for table in reader.map(lambda m: m.get_data_with_locations(), max_workers=8):
    ...

# or everything in one table, with message_id, shortName, parameterId, step, startStep, level, typeOfLevel and datetime columns
table = GribReader("gfs.grib2").to_table(max_workers=8)
```

- At most `prefetch` messages (default 2 x `max_workers`) are in flight, so memory stays bounded on huge files.
- An exception in your function is raised from the iterator and the remaining work is cancelled.
    Breaking out of the loop stops the pool.
- `to_table` holds the whole result in memory. For big files use `map` and write each table out as you go.
- Messages of one reader may be decoded from any number of threads, so your own `ThreadPoolExecutor` works too.
    Iterating the reader (the file read) is sequential, and the reader must be fully configured (`with_*`) before decoding starts.

Measured on a 10 core M2 Pro (wall time of the whole file, 1 / 2 / 4 / 8 workers):

| Scenario | Sequential loop | 1 | 2 | 4 | 8 | Speedup at 8 |
|---|---|---|---|---|---|---|
| HRRR (170 x 1.9M points), `map(get_data)` | 1.60 s | 1.54 s | 0.84 s | 0.48 s | 0.33 s | 4.8x |
| GFS subset, `map(get_data)` | 1.02 s | 0.97 s | 0.52 s | 0.28 s | 0.19 s | 5.4x |
| HRRR, `to_table()` of the first 40 messages | n/a | 2.14 s | 1.27 s | 0.84 s | 0.65 s | 3.3x |
| GFS subset, `to_table()` | n/a | 4.15 s | 2.23 s | 1.27 s | 0.88 s | 4.7x |
| HRRR, `map(get_data_with_locations)`, 100,000 locations | 2.55 s | 2.49 s | 1.62 s | 1.19 s | 1.01 s | 2.5x |
| GFS subset, `map(get_data_with_locations)`, 100,000 locations | 1.68 s | 1.63 s | 1.11 s | 0.72 s | 0.64 s | 2.6x |

The locations runs scale less because the first message of each grid has to build the nearest point lookup (0.5 s for HRRR, 0.3 s
for GFS) before the others can reuse it. That part is sequential, the rest scales. `get_data` also got faster even without threads
(HRRR 11.4 s to 1.6 s): the coordinates of a grid are computed once and shared by every message with that grid.

## Memory and the number of workers

Parallel decoding uses more memory by design. It doesn't leak, but every message in flight holds its whole decoded field and the
table made from it. Up to `prefetch` messages (2 x `max_workers` by default) are in flight. `max_workers` defaults to the number
of CPUs, up to 32. So the peak grows roughly in line with the number of workers and with the size of the grid. On the
ECMWF IFS 0.1 degree open data, with 6.5 million points a field, writing 16 fields with `to_parquet` peaked at:

| `max_workers` | 1 | 2 | 4 | 10 |
|---|---|---|---|---|
| Peak memory | 0.8 GB | 1.3 GB | 2.3 GB | 5.0 GB |
| Wall time | 10.3 s | 5.5 s | 3.2 s | 2.4 s |

That's about 0.24 GB more per message in flight on this grid. A field with fewer points costs proportionally less, e.g. about
6 times less on a 0.25 degree global grid (an estimate from the number of points, not measured).

On a machine with little memory, such as a Raspberry Pi, a small VM or container, or an embedded board, pass a small
`max_workers` (1 or 2) or a small `prefetch`. Plain iteration (`for m in reader`) holds one message at a time. Fewer workers make
it slower, but the results are the same.

**Less memory for locations:** Arrow's default allocator keeps freed memory for later use. For an export with locations, its `system`
allocator lowers the peak by 25 to 40 % at 8 workers on Linux, in about the same time:

    ARROW_DEFAULT_MEMORY_POOL=system python export.py

| `to_parquet`, 100,000 locations, 8 workers | x86, default → `system` | ARM, default → `system` |
|---|---|---|
| GFS | 453 → 337 MB | 442 → 297 MB |
| HRRR | 493 → 369 MB | 479 → 346 MB |
| Multi-grid | 459 → 301 MB | 442 → 266 MB |
| Mixed grids | 462 → 309 MB | 425 → 273 MB |

Set it in the environment, before pyarrow is imported: `pa.set_memory_pool` does not have the same effect. With one worker the
difference is small (9 to 53 MB). Leave the default for whole grids: there `system` was 8 % slower and saved little or nothing. All the
variants are in [benchmarks/RESULTS.md](https://github.com/hugopendlebury/gribtoarrow/blob/main/benchmarks/RESULTS.md#update-memory-allocators-on-linux-1-january-2027).

## Compared with eccodes-python and xarray in parallel

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/benchmarks/results/readme_scaling_dark.png">
  <img alt="HRRR full decode to Parquet by number of workers: gribtoarrow to_parquet into one file falls from 3.2 s to 1.5 s, xarray + cfgrib + Dask stays between 24 and 33 s" src="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/benchmarks/results/readme_scaling.png">
</picture>

Each tool writes a full decode of each file, and 100,000 nearest-point locations, to Parquet (wall seconds of the whole process
/ peak memory summed over all processes, median of 3 runs, 31 December 2026; gribtoarrow's locations 1 January 2027). gribtoarrow is `to_parquet(max_workers=8)` with its
default settings, a file per worker; `single_file=True` takes the same time (within 6 %). The others show their fastest
configuration: every tool was run at 1, 2, 4 and 8 workers on 6 December, and the fastest of those were run again.

| file | scenario | gribtoarrow, 8 threads | eccodes-python, best | xarray + cfgrib (+ Dask), best | gribtoarrow vs xarray |
|---|---|---|---|---|---|
| GFS 0.25° | full decode (52 M rows) | **1.1 s** / 0.9 GB | 2.8 s ¹ / 2.9 GB | 4.1 s / 1.3 GB (Dask threads) | 3.9x faster |
| HRRR | full decode (50 M rows) | **1.5 s** / 1.4 GB | 4.0 s ¹ / 4.1 GB | 24.0 s / 3.4 GB (Dask threads) | 16x faster |
| multi-grid | full decode (28 M rows) | **1.3 s** / 0.3 GB | 2.4 s ¹ / 1.3 GB | 25.3 s / 0.4 GB (Dask threads) | 19x faster |
| regular + Lambert mixed | full decode (51 M rows) | **1.3 s** / 1.3 GB | 3.9 s ¹ / 3.2 GB | 123 s / 5.8 GB (sequential) ³ | 96x faster |
| GFS 0.25° | 100,000 locations | **1.2 s** / 0.37 GB | ² | 9.8 s / 0.42 GB (Dask threads) | 8.0x faster |
| HRRR | 100,000 locations | **1.7 s** / 0.5 GB | ² | 44.6 s / 1.7 GB (sequential) | 26x faster |
| multi-grid | 100,000 locations | **1.6 s** / 0.36 GB | ² | 35.9 s / 0.7 GB (sequential) ⁴ | 22x faster |
| regular + Lambert mixed | 100,000 locations | **1.2 s** / 0.4 GB | ² | 115 s / 6.0 GB (sequential) ³ | 94x faster |

¹ An 8-process pool where each process writes its own file, not counting the time to merge them. Merging into one file costs
another 5–8.6 s, so end to end it is about as fast as a plain loop.
² eccodes' own nearest search is too slow at 100,000 locations (hours) to parallelise usefully; see the full report.
³ A single run, as it takes over a minute. Dask did not help on this file.
⁴ With 8 Dask threads: 36.0 s / 0.36 GB, the same memory as gribtoarrow.

What limits each tool:

- **One `pq.ParquetWriter` is serial.** It caps a loop that sends every table to one writer near the time of writing the file
    sequentially (about 5–9 s here), however many workers decode. `to_parquet` encodes in the worker threads, for one file too
    (see [Write Parquet in parallel](parquet.md#write-parquet-in-parallel)).
- **gribtoarrow** is 1.6–2.9x faster on 8 threads than on 1 for a decode, and 1.2–2.0x for locations: one thread has less to do since
    shared columns are encoded once, so there is less to divide. The multi-grid file is no faster on 8 threads than on 4 (1.31 and
    1.22 s for the decode, 1.61 and 1.66 s for locations).
- **eccodes-python** releases the GIL and has no lock of its own. Raw decoding scales on threads (5.9x at 8 threads with a
    thread-enabled libeccodes), and a process pool reaches 3.2–3.8x. Every process holds its own copy of the data, though, and one
    output file needs a merge afterwards.
- **xarray + cfgrib** serialises all eccodes access through one global lock (`ECCODES_LOCK` in `cfgrib/xarray_plugin.py`), so
    Dask threads gain little (1.0–2.9x at 8). Dask processes avoid the lock but need 2–8 GB and were not faster here. The cfgrib
    open (1.7 s on GFS, 19–24 s on HRRR, 21 s on the multi-grid file, 110 s on the mixed file) happens before any parallel work
    and isn't reduced by it.

Every parallel output (184 on 6 December, 186 on 31 December, 48 on 1 January) was bit-identical to the same tool's sequential output, and
gribtoarrow's decode with `longitudes="file"` was bit-identical to eccodes-python's in every column. The details, including the per-worker tables, are in
[benchmarks/RESULTS.md](https://github.com/hugopendlebury/gribtoarrow/blob/main/benchmarks/RESULTS.md#parallel-decoding-1-8-workers).
