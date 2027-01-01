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
- **Several files:** `pl.concat([gta.scan_grib(f) for f in files])` skips messages in each of them.
- Not supported: readers with `with_derived`, and Zarr stores.

Measured on an Apple M2 Pro after the first query, best of 3 (the last row: one run):

| query | GFS (154 messages, 160 M rows) | HRRR (170 messages, 324 M rows) |
|---|---|---|
| mean of `2t`, polars / DuckDB | 0.11 s / 0.12 s | 0.07 s / 0.07 s |
| `count(*)`, DuckDB | 0.05 s | 0.10 s |
| mean of every `shortName`, polars / DuckDB | 0.9 s / 1.0 s | 1.7 s / 2.0 s |
