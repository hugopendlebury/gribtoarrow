# Why gribtoarrow

## Background

Having worked with meteorological data using the ECMWF tooling for a while I became familiar with the structure of GRIB files
and many of the command line tools provided by ECMWF. However extracting the data was a pain. It relied on legacy C code,
written by someone who had left the company, which was poorly structured and lacked tests. The codebase was inflexible and
needed preprocessing and a lot of glue at the shell level. Because of missing tools on the CI/CD servers and a black box
executable, the main logic couldn't be tested well.

gribtoarrow was created to overcome these problems. It abstracts away the low level detail and exposes the data in Arrow format.
Arrow is a key component of most modern data ecosystems. With a column based, zero copy format, filtering, calculations,
joining, aggregating and saving to files or databases are a few lines of polars, pandas, duckdb or pyarrow. You can mix and
match tools. For example, keep most of the logic in polars and hand the same data to duckdb for its geospatial functions,
without copying it.

## Compared with other tools

- **Fast to open and fast on locations.** There is no index or hypercube build, nearest-point lookups are cached per grid, and
    there is an exact k-d tree for Lambert and other projected grids. That makes it 1.9–96x faster than xarray + cfgrib on the
    benchmarks, and 111–294x faster than an eccodes-python loop at many locations or on Lambert grids.
- **Parallel without a lock.** `map`, `to_table` and `to_parquet` decode and write on threads in one process. On 8 threads, `to_parquet` decodes to Parquet 4.9–9.7x faster than a
    sequential loop with one writer, and locations run 1.7–6.2x faster, with the per-grid caches shared between threads and no data copied between processes.
- **Low, bounded memory.** Messages stream; peak memory is the decoded field times the messages in flight, and for locations not even
    the field: only the values asked for are kept. In one process it used 3–15x less
    memory than xarray at 100,000 locations. With 8 workers it used 0.3–1.4 GB, against 2–8 GB for xarray with Dask processes
    and 6–8.5 GB for xarray on the mixed file. Fewer workers or a smaller `prefetch` lower the peak.
- **One row per grid point (or location), per message.** Nothing is merged, dropped or invented. cfgrib silently dropped 5–15
    messages per file and invented 15 all-NaN ones on the mixed file.
- **Correct nearest points.** No 0/360 seam errors. Results match eccodes and a brute-force search, and values are bit-identical
    to eccodes.
- **Arrow native.** It hands data zero-copy to polars, duckdb and pyarrow, and writes Parquet directly.
- **Remote subsets.** `from_url` downloads only the messages you select, using the `.idx` / `.index` files.
- **Zarr too.** `gribtoarrow.open()` reads Zarr v2 and v3 stores with the same `Field` interface. For points that are close
    together, and for 3-D variables at a few levels, it fetches only the blosc blocks it needs: on ARCO-ERA5 it downloaded 6.5–7.4x
    fewer bytes than xarray and was 3.9–8.2x faster on a slow link. It is not faster when nothing can be skipped, and TensorStore
    was faster on a single field and on local data (see [Reading Zarr](../guide/zarr.md#reading-zarr)).

Use xarray instead when you want labelled n-dimensional arrays: arithmetic across dimensions, resampling, aligning datasets,
writing Zarr or NetCDF (gribtoarrow only reads Zarr), or a whole archive opened as one lazy dataset (with Kerchunk/VirtualiZarr).
