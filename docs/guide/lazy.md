# Lazy queries (polars, DuckDB)

`scan_grib` gives a polars `LazyFrame` and `grib_dataset` a `pyarrow.dataset.Dataset` for DuckDB. Both have the rows and columns
of `to_table`, but read only what a query needs: a filter on the message columns decides which messages are decoded.

```python
import duckdb, polars as pl
import gribtoarrow as gta

frame = gta.scan_grib("hrrr.t00z.wrfsfcf00.grib2")
frame.filter(pl.col("shortName") == "2t", pl.col("Latitudes") > 40).select(pl.col("Values").mean()).collect()

forecast = gta.grib_dataset("hrrr.t00z.wrfsfcf00.grib2")
duckdb.sql("select avg(Values) from forecast where shortName = '2t' and Latitudes > 40")
duckdb.sql("select distinct shortName, level from forecast")      # from the headers, nothing is decoded
```

Both decode one message of the 170. Instead of a path they take a configured reader: `with_locations`, `with_shapes`, `with_h3`,
`with_conversions` and `where` apply, e.g. `gta.scan_grib(GribReader(path).with_locations(stations))`. For a URL, select the
messages first: `gta.scan_grib(GribReader.from_url(url, where=...))`.

- **Conditions that skip messages:** those on `message_id`, `shortName`, `parameterId`, `step`, `startStep`, `level`,
    `typeOfLevel` and `datetime` (also `forecast_date` and `modelNo` with `identity_columns=True`, and `variable` and `units` with
    `variable_names=`), also when combined with conditions on values or coordinates, which are then applied to the decoded rows.
- **In DuckDB**, comparisons, `IN` and `IS NULL` skip messages. `LIKE` and functions of a column give the right rows but decode
    every message.
- **The first query reads the headers** (0.2 s for GFS, 0.4 s for HRRR); later queries of the same frame or dataset do not.
- **`shortName` and `typeOfLevel` are strings**, not dictionaries as in `to_table`: DuckDB does not push filters on dictionary
    columns down.
- **Several files** are one table, see [below](#several-files).
- Not supported: readers with `with_derived`, and Zarr stores.

## Several files

A forecast is often a file for each step. Pass a list of files, or a pattern (`**` matches directories):

```python
frame = gta.scan_grib("gfs.t00z.pgrb2.0p25.f*", include_file_paths="file")
frame.filter(pl.col("shortName") == "2t", pl.col("step") <= 24).collect()

forecast = gta.grib_dataset(["f000.grib2", "f003.grib2"], include_file_paths="file")
duckdb.sql("select file, avg(Values) from forecast where shortName = '2t' group by file")
```

The rows are those of the files one after another, in the order of the list, or of the names for a pattern. A pattern leaves out
`.idx` and `.index` files, which often lie next to the GRIB files.

- **`include_file_paths="file"`** adds a last column of that name with the path. `message_id` starts at 0 in every file, so the two
    together identify a message. A filter on the path leaves out whole files without reading their headers.
- **`configure=`** sets up the reader of the files. It is called once, and the nearest points of a grid are computed once for all
    the files:

    ```python
    gta.scan_grib("gfs.t00z.pgrb2.0p25.f*", configure=lambda reader: reader.with_locations(stations))
    ```

- **Headers** are read in threads, a few files ahead of the decoding, so a query with a limit does not read them all. A filter on
    `step` does need the headers of every file.
- **Open files:** a scan keeps at most 16 open, however long the list is.
- **Readers:** a list may also hold `GribReader` objects, e.g. one `GribReader.from_url(url, where=...)` for each step. They must have
    the same settings and columns. Configure each of them: `configure=` is for files.

## Speed

Measured on an Apple M2 Pro after the first query, best of 3 (the last row: one run):

| query | GFS (154 messages, 160 M rows) | HRRR (170 messages, 324 M rows) |
|---|---|---|
| mean of `2t`, polars / DuckDB | 0.11 s / 0.12 s | 0.07 s / 0.07 s |
| `count(*)`, DuckDB | 0.05 s | 0.10 s |
| mean of every `shortName`, polars / DuckDB | 0.9 s / 1.0 s | 1.7 s / 2.0 s |

Over 20 such GFS files (2.5 GB, 3,080 messages): the mean of `2t` in each file takes 3.0 s the first time, with reading the headers, and
1.3 s after that. `2t` at 100,000 locations takes 2.3 s with `configure=`, and 10 s as a `pl.concat` of a scan for each file, which
looks the nearest points up again in each.
