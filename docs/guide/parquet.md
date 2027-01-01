# Writing Parquet

## Export a whole file to Parquet with low memory use

Every message is a separate table, so you can stream a file of any size to Parquet. Only one message is held in memory at a
time:

```python
import pyarrow as pa
import pyarrow.parquet as pq
from gribtoarrow import GribReader

schema = pa.schema([
    ("shortName", pa.string()), ("step", pa.int64()),
    ("Latitudes", pa.float64()), ("Longitudes", pa.float64()), ("Values", pa.float64()),
])

with pq.ParquetWriter("hrrr.parquet", schema, compression="zstd") as writer:
    for m in GribReader("hrrr.t00z.wrfsfcf00.grib2"):
        data = m.get_data()
        n = data.num_rows
        writer.write_table(pa.table({
            "shortName": pa.repeat(m.get_short_name(), n),   # or pa.DictionaryArray to save space
            "step": pa.repeat(m.get_step(), n),
            **{name: data[name] for name in data.column_names},
        }, schema=schema))
```

The same pattern works with `get_data_with_locations()`. In the benchmarks below, extracting 100,000 locations from all 170
messages of a 1.9 million point HRRR file and writing 17 million rows to Parquet peaks at **388 MB**. xarray + cfgrib needs
**1.7 GB** for the same job. On a file that mixes a regular lat/lon grid and a Lambert grid, the figures are **333 MB vs 5.3 GB**.

## Write Parquet in parallel

One `pq.ParquetWriter` is serial, so once decoding is parallel the Parquet write becomes the bottleneck (on a 26-message HRRR subset, 7.8 s of a
10.3 s sequential run). `GribReader.to_parquet` decodes **and** encodes in the worker threads, with the GIL released: every
thread appends row groups (one per message) to its own file, or hands them encoded to the one file.

```python
from gribtoarrow import GribReader

result = GribReader("hrrr.t00z.wrfsfcf00.grib2").to_parquet("hrrr_parquet/", max_workers=8)
print(result.rows, result.messages, result.files)

# hive partitions (one file per message), e.g. to prune by variable when reading
GribReader("gfs.grib2").to_parquet("gfs/", partition_by=["shortName", "typeOfLevel"])

# one file instead of a directory: decoding and encoding are parallel, only appending the bytes is not
GribReader("gfs.grib2").to_parquet("gfs.parquet", single_file=True)

# read it back, in file order
import pyarrow.parquet as pq
table = pq.read_table("hrrr_parquet/").sort_by("message_id")

# a partitioned export: the keys come back from the directory names
import polars as pl
pl.scan_parquet("gfs/**/*.parquet", hive_partitioning=True)   # a glob needs hive_partitioning=True in polars
pl.scan_parquet("gfs/")                                        # a directory finds them by itself
```

- The columns and types are those of `to_table()`, so `pq.read_table(dir)`, `pl.scan_parquet(dir + "/**/*.parquet")` and duckdb
    read the same rows. With more than one worker the row order is not deterministic: sort by `message_id`.
    With `partition_by` the key columns are only in the directory names (as with `pyarrow.dataset.write_dataset`), not in
    the files: a column inside the files could not agree with both the dictionary that `pq.read_table(dir)` infers and the
    string / integer that `pyarrow.dataset.dataset(dir, partitioning="hive")`, polars and duckdb infer. Every file has the
    same schema, and all of these read the directory and add the keys back:
    `pq.read_table(dir)`, `ds.dataset(dir, partitioning="hive")`, `pl.scan_parquet(dir + "/**/*.parquet",
    hive_partitioning=True)` and duckdb `read_parquet(dir + '/**/*.parquet', hive_partitioning=true)`. Hive discovery infers
    `string` for `shortName`, `int32` for integers such as `level` and `step` (`int64` if a value does not fit), `double` for
    decimals; `pq.read_table` gives dictionaries. Cast to the `to_table()` types if you need them (`TableReader` does).
    A text key whose values all look like numbers is inferred as a number: pass
    `partitioning=pyarrow.dataset.partitioning(flavor="hive", schema=...)` for such keys.
- **polars and globs:** `pl.scan_parquet(dir)` finds the keys, but a glob (`dir + "/**/*.parquet"`) silently leaves them
    out unless you pass `hive_partitioning=True`. duckdb finds them in a glob by itself, wildcards on a key included
    (`read_parquet('gfs/shortName=*/typeOfLevel=surface/*.parquet')`).
- **A file on its own:** each file also keeps its keys in its Parquet metadata, as JSON under `gribtoarrow:partition`
    (`{"shortName": "2t", "step": 6}`) and with their exact types under `gribtoarrow:partition.arrow`, so a file moved out
    of its directory still says what it holds. `TableReader(file)` / `open_table(file)` add them back as columns;
    `pq.read_schema(file).metadata[b"gribtoarrow:partition"]` shows them. `pq.read_table(file)` on a file still in its
    directory also takes them from its path.
- Exports written by older versions kept the keys in the files as dictionaries: read those with `partitioning=None`.
- `with_locations`, conversions, `from_bytes` and `from_url` readers all work, as in `to_table`.
- `layout="normalized"` writes the coordinates once per grid (`grid/`: `grid_id`, `point`, `Latitudes`, `Longitudes`) and
    a `values/` table with `grid_id`, `point` (uint32) and `Values`; join on `grid_id` and `point` to get the long table.
- Options: `compression` / `compression_level`, `byte_stream_split` (float encoding), `float32` (lossy, halves `Values`),
    `row_group_size`, `max_rows_per_file`, `prefetch`. Memory stays bounded: about `2 x max_workers` messages are in flight.
- If `path` exists it raises `FileExistsError` unless `existing="overwrite"`. The output is written to a hidden temporary sibling
    and renamed to `path` only when everything succeeded, so a failure never leaves a half written dataset that looks complete
    (a hard kill can leave the `.name.tmp-*` directory behind).

The columns with one value per message (`message_id`, `shortName`, `step`, `datetime`, ...) are stored as that value and a count,
without going through their rows, and the row groups are encoded in the worker threads, also for one file
(`gribtoarrow/_parquet_groups.py`; pyarrow encodes the other columns). The files are ordinary Parquet.

The columns that messages of one grid share (the coordinates; the locations, their nearest points and distances) are encoded for
the first message of the grid, and the encoded pages are written again for the others. The pages kept are limited to 256 MB for
each export. Exports of 100,000 locations without and with this, zstd level 3, median of 3, in seconds / peak memory:

| File | 1 worker | 8 workers |
|---|---|---|
| GFS subset | 6.5 → 2.6 s / 248 → 215 MB | 2.1 → 1.0 s / 606 → 523 MB |
| HRRR | 7.9 → 3.7 s / 429 → 375 MB | 2.2 → 1.4 s / 843 → 653 MB |
| Multi-grid | 10.1 → 2.6 s / 284 → 239 MB | 2.5 → 1.4 s / 563 → 495 MB |
| Mixed types | 1.8 → 1.2 s / 342 → 333 MB | 1.0 → 0.8 s / 742 → 659 MB |

They also gain from a shorter search for the nearest points of each regular grid (GFS 0.9 → 0.3 s).

Whole files on a 10 core M2 Pro, wall time (median of 3). The first two times are before and after storing constant columns as one
value (pyarrow 27, HRRR median of 2), the third is with the shared columns encoded once as well (pyarrow 26.0.1):

| File | `single_file=True`, 1 worker | `single_file=True`, 8 | file per worker, 1 | file per worker, 8 | normalized, 8 |
|---|---|---|---|---|---|
| HRRR, 170 messages, 324 M rows (5.0 GB) | 36.8 → 23.1 → 13.6 s | 35.6 → 4.0 → 2.8 s | 43.9 → 23.6 → 14.4 s | 7.1 → 4.1 → 2.7 s | 6.5 → 2.9 → 2.7 s (239 MB) |
| GFS subset, 154 messages (267 MB) | 17.4 → 11.3 → 7.4 s | 17.4 → 1.9 → 1.3 s | 21.6 → 11.4 → 7.4 s | 3.5 → 1.9 → 1.3 s | 3.4 → 1.6 → 1.4 s (248 MB) |
| Mixed types, 52 messages, 50.6 M rows (791 MB) | 7.1 → 4.0 → 2.6 s | 6.0 → 1.0 → 0.7 s | 7.3 → 4.1 → 2.6 s | 1.6 → 1.0 → 0.8 s | 1.6 → 0.9 → 0.8 s (82 MB) |
| Multi-grid, 714 small messages, 27.8 M rows (57 MB) | 3.6 → 2.4 → 1.6 s | 3.6 → 1.0 → 0.8 s | 4.5 → 2.4 → 1.6 s | 1.0 → 1.0 → 0.9 s | 1.0 → 1.1 → 0.9 s (53 MB) |

- One file is now written as fast as a file per worker. Many small messages gain least at 8 workers: there most of the time goes
    to the Python work of each message.
- Peak memory grows with the workers (HRRR in one file: 0.5 GB at 1, 1.5 GB at 8 workers); `prefetch` limits it.
- The normalized layout writes the coordinates once: HRRR shrinks from 5.0 GB to 233 MB and mixed types from 785 to 79 MB.
    On files whose coordinates already compress well (GFS, multi-grid) it is no smaller.
- `byte_stream_split` is off by default: it made HRRR 29 % smaller but GFS 2.5x and multi-grid 2x larger. lz4 / snappy were about
    10 % faster and 6-20 % larger than zstd; `float32` saved nothing on these files. See `benchmarks/RESULTS.md`.
