# Table metadata: what a table needs to give GRIB's answers

As of 12 December 2026. Issue #43, phase 4 (files) and the follow-up for query results.

## Summary

`TableReader` gives GRIB's answers from a table (Parquet, an Arrow table, a query result). For most work the table's own
columns are enough. A few attributes describe a **grid** or a **message** rather than a point, and `to_table()` has no
column for them: the shape of the grid (`Ni`, `Nj`), the earth radius, the run (`forecast_date`) and the member
(`modelNo`).

- **Files:** `to_parquet` writes them in the footer of every file, as Parquet key-value metadata. `TableReader` and
  `open_table` read them from the footers. Nothing to do for the user; the columns are unchanged.
- **Query results** (DuckDB, polars, ADBC, any database): footer metadata does not survive a query, so the attributes
  travel as data instead: a small grid table passed as `grids=`, and the run and member as ordinary columns (planned,
  see "Query results").

## Which features need which attribute

| Attribute | Needed by | Not needed by |
|---|---|---|
| **Grid shape** (`Ni`, `Nj`) | `with_shapes(cells="touched" / "fraction")` on Lambert, polar stereographic and rotated grids. On those grids, also the test of whether a location just outside the domain is inside (`with_locations`, and `if_empty="nearest"` of shapes) | Regular lat / lon grids (the shape is recovered from the coordinates), `cells="centre"`, the choice of the nearest point inside the domain, `nearest="valid"`, `neighbours`, `interpolate="idw"`, geometry, wind, `local_time` |
| **Earth radius** | The `distance` column, `max_distance`, and the 75 km default reach of `nearest="valid"` | Which point is nearest, idw values, the domain test. The radius scales every distance by the same factor, so rankings, weights and distance-to-spacing ratios do not change |
| **Run and member** (`forecast_date`, `modelNo`) | The `forecast_date` / `modelNo` columns of location and shape results; `TableField.reference_time` / `member`; `where(forecast_date=...)`; keeping runs and members apart when the table has no `message_id` column | Everything else |
| **`gridType`** | Nothing (informational) | |

## Files: Parquet footer metadata (phase 4)

Every file written by `to_parquet` (long, `single_file`, partitioned, and `grid/` and `values/` of the normalized
layout) holds in its footer:

| Key | Content |
|---|---|
| `gribtoarrow:grids` | JSON list, one entry per grid of the messages in the file: `{"key", "gridType", "Ni", "Nj", "points", "radius_km"}`, plus `"grid_id"` in the normalized layout. `key` is an md5 of the grid's latitude / longitude columns as written, which `TableReader` computes again from the rows it reads |
| `gribtoarrow:messages` | JSON object `{message_id: {"forecast_date", "modelNo", "radius_km"}}`, for the files with a `message_id` column (a key which is a column of the file is not repeated) |

`TableReader` uses them as follows:

- **Shape.** A grid that is not a regular lat / lon grid and whose entry has `Ni * Nj` points gets the shape `(Nj, Ni)`.
  A regular grid keeps the axes recovered from its coordinates. `grid_shape=(nj, ni)` gives a shape to a table without
  metadata and wins over it.
- **Radius**, per field: `radius=`, else the radius of the field's message, else the grid's, else 6371.229 km. Two
  messages on the same coordinates but different earth shapes (as in `lambert_mixed_regular.grib`) each keep theirs.
- **Run and member** come from `gribtoarrow:messages` by `message_id` when the table has no such column.
- **Entries that disagree** (files saying different things about the same grid or message) are merged field by field:
  a field they disagree on is unknown, the others are kept. A malformed entry is ignored, never an error.

Metadata is added when a writer closes (`ParquetWriter.add_key_value_metadata`, pyarrow 17 and later; gribtoarrow
needs pyarrow 18, the first that casts polars' view types).

### Space

The attributes are the same for every row of a grid or message, but as Parquet columns they would cost almost nothing:
on a 275,772-row export, three constant columns (run, member, radius) add 1 kB to 1.18 MB (0.08%), because Parquet
encodes a constant column in a few bytes. In memory they cost far more: 6.6 MB of 26 MB as Arrow columns, and one value
per row in a row-oriented database such as Postgres. The main reason for metadata is that these are properties of a
grid or a message, not of a point: one value per grid cannot disagree with itself.

## What survives a query (tested)

| Path | Footer metadata |
|---|---|
| `TableReader` / `open_table` on a path or a `pyarrow.dataset` | kept (the footers are read; no data page) |
| `pq.read_table(file)` / `pq.read_table(directory)` | lost (the table's schema does not carry the footer's metadata) |
| DuckDB `SELECT ... FROM read_parquet(...)`, then Arrow | lost |
| DuckDB `parquet_kv_metadata('export/**/*.parquet')` | readable as rows, in SQL |
| DuckDB `COPY ... TO ... (FORMAT parquet, KV_METADATA {...})` | can write it |
| polars (scan, or a round trip of an Arrow table) | lost |
| An Arrow table through DuckDB | lost |
| ADBC result sets (Postgres, Snowflake, ...) | lost: a database table has no place for Arrow metadata, and a result's schema is made from its column types |

So a query result never carries footer metadata. For query results, the attributes must travel as data.

## Query results (planned)

### 1. Run and member as columns

`gribtoarrow:messages` is keyed by `message_id`, the position of a message in its file. Two exports loaded into one
database table reuse the same ids, so the key cannot identify a message in a database. The run and the member must be
columns there:

- `to_parquet(identity_columns=True)` (and `to_table(identity_columns=True)`) add `forecast_date` and `modelNo` columns,
  with the types the location results already use. Off by default, so the default schema does not change.
- `TableReader` already uses such columns: they keep runs and members apart, fill the result columns, and work in
  `where(forecast_date=..., modelNo=...)`.
- Cost: nearly nothing in Parquet (see "Space"); one value per row in a row-oriented database.

### 2. A grid table: `grids=`

The grid attributes go in a small table, one row per grid, which can live next to the data in any database:

| Column | Type | |
|---|---|---|
| `grid_id` | int64 | the normalized layout's id (the reliable key in a database) |
| `key` | string | the md5 of the coordinates, for a long table read in the order it was written (optional) |
| `gridType` | string | informational |
| `Ni`, `Nj` | int64, nullable | the shape |
| `radius_km` | float64, nullable | the earth radius |

- `TableReader(source, grids=...)` / `open_table(..., grids=...)` take it as anything table-like: a path, an Arrow table,
  a record batch reader, a DuckDB relation, an ADBC cursor's result (`cursor.fetch_arrow_table()`), polars.
- Entries of `grids=` win over footer metadata; `grid_shape=` and `radius=` win over both.
- The export writes it: `to_parquet(layout="normalized")` adds the grid table under `grids/` in the output directory,
  and `gribtoarrow.export_grids(path)` gives it for any export (from the footers), ready to load into a database.

### 3. The normalized layout from two queries

Matching a grid by the md5 of its coordinates needs the rows in the order they were written and exact float64
coordinates. A query guarantees neither (no `ORDER BY`, NUMERIC or float32 columns), so in a database the normalized
layout is the reliable one: `grid_id` and `point` say where each value belongs without comparing floats.

- `open_table(values=..., grid=..., grids=...)` takes the two parts of a normalized export as separate sources
  (`SELECT * FROM grid_points`, `SELECT * FROM values WHERE ...`), as the directory form does today.

### 4. DuckDB users

The footer metadata of an export can be read in SQL with `parquet_kv_metadata()`, and the grid table loaded with
`read_parquet('export/grids/*.parquet')`. A README recipe will show a DuckDB query passed to `open_table` with
`grids=`.

## Without any metadata

A table with no metadata and no `grids=` behaves as before: regular grids work fully; other grids support
`cells="centre"` only (`touched` / `fraction` raise a `ValueError` that points to `grid_shape=`); the radius is
`radius=` or 6371.229 km; `forecast_date` is the valid time and `modelNo` is null.
