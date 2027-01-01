# Table metadata: what a table needs to give GRIB's answers

As of 12 December 2026. Issue #43, phase 4 (files) and its follow-up for query results.

## Summary

`TableReader` gives GRIB's answers from a table (Parquet, an Arrow table, a query result). For most work the table's own
columns are enough. A few attributes describe a **grid** or a **message** rather than a point, and `to_table()` has no
column for them: the shape of the grid (`Ni`, `Nj`), the earth radius, the run (`forecast_date`) and the member
(`modelNo`).

- **Files:** `to_parquet` writes them in the footer of every file, as Parquet key-value metadata. `TableReader` and
  `open_table` read them from the footers. Nothing to do for the user; the columns are unchanged.
- **Query results** (DuckDB, polars, ADBC, any database): footer metadata does not survive a query, so the attributes
  travel as data instead: a small grid table passed as `grids=`, and the run and member as ordinary columns (see
  "Query results").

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

## Query results

### 1. Run and member as columns

`gribtoarrow:messages` is keyed by `message_id`, the position of a message in its file. Two exports loaded into one
database table reuse the same ids, so the key cannot identify a message in a database. The run and the member must be
columns there:

- `to_table(identity_columns=True)` and `to_parquet(identity_columns=True)` (every reader: `GribReader`, `ZarrReader`,
  `TableReader`) add `forecast_date` (`timestamp[us]`) and `modelNo` (`uint8`) after `datetime`: the names and types the
  location and shape results already have (they have the columns already, so nothing changes there; the names are the
  same under `names="legacy"` and `"v1"`). Off by default, so the default schema does not change. Null where the reader
  does not know the run or the member (a GRIB message without a perturbation number, a Zarr store, a derived field takes
  its end field's).
- In the normalized layout the columns are in `values/`. When they are written, `gribtoarrow:messages` does not repeat
  them (it keeps the radius of each message).
- They can be partition keys: `to_parquet(partition_by=["forecast_date"])` (or `["modelNo"]`) writes
  `forecast_date=2024-03-15%2000%3A00%3A00/` and `modelNo=1/` directories. Without `identity_columns=True` those names
  are keys of the message, as before (a `ValueError` where the message has none). `TableReader` reads the directory name
  of a time key (`forecast_date`, `reference_time`, `datetime`, `valid_time`) as a timestamp, so `where(forecast_date=...)`
  works on a partitioned export.
- `TableReader` uses such columns: they keep runs and members apart (also without a `message_id` column), fill the
  `forecast_date` / `modelNo` columns of the results, and work in `where(forecast_date=..., modelNo=...)`.
  The fields of a table without `message_id` are the distinct values of the identifying columns (and, in the
  normalized layout, of `grid_id`). A field holds each point of its grid once, so two messages with the same values
  of all of them (the same parameter, level, step, run and member, on one grid, or on two grids of a long table, whose
  grid is its coordinates) cannot be told apart: the table is refused with a `ValueError` which names the identity and
  the number of repeated rows, instead of rows being lost or invented. Keep `message_id` in the query, or pass
  `field_by=` columns which tell the messages apart (an explicit `field_by=` is the user's grouping and is not checked: it may merge fields on purpose). `GribReader` warns about such files.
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

- `TableReader(source, grids=...)` / `open_table(..., grids=...)` (and `gribtoarrow.open(path, grids=...)`) take it as
  anything table-like: a path (a Parquet file or directory), a dataset, an Arrow table or batch, a record batch reader, a
  DuckDB relation, an ADBC cursor's result (`cursor.fetch_arrow_table()`), a polars DataFrame.
- The column names are exactly these (there is no other spelling of them in gribtoarrow); any subset is fine, but a table
  needs `grid_id` or `key`, and every row one of them. Any integer type is accepted for the integers, any number
  (also a decimal) for `radius_km`, a dictionary of strings for the strings; an all-null column of no type (a SQL `NULL`)
  is read as nulls. Anything else is a `ValueError` which names the column; so does an unknown column, a `Ni` / `Nj` which is
  not positive and a `radius_km` which is not a positive finite number.
- A normalized source matches a grid by `grid_id`, a long table by `key` (the md5 of its coordinates as the reader reads
  them, so the rows must be in the order they were written, with the exact float64 coordinates).
- **Precedence**, field by field: `grid_shape=` and `radius=` win over the grid table, which wins over the footer
  metadata, which wins over the defaults. A null in the grid table is no answer: the footers' value for that field is used.
  The grid table's radius of a grid also wins over the footers' radius of a message on it. A regular lat / lon grid keeps the
  axes recovered from its coordinates, as before.
- **`Ni` x `Nj` which is not the number of points of the grid** is ignored, silently: the entry gives no shape (the
  centre results are unaffected; `cells="touched"` / `"fraction"` on a grid with no other structure raise the "no grid
  structure" `ValueError`, which says that an entry gave another `Ni x Nj` for the grid of that many points).
- **A grid whose messages have different earth radii.** A normalized export gives each earth radius of a set of
  coordinates its own `grid_id` (and so its own row in `grids/` with its radius), so the normalized query
  (`open_table(values=, grid=, grids=)`) gives GRIB's distances. A long export's grid table is keyed by the
  coordinates, so a key with two radii has no radius (null) and a query, which has no footers either, uses 6371.229 km for
  every message of it. For files whose messages use different earth shapes on the same grid use the normalized layout
  for query results, or pass `radius=`.
- **Duplicate rows** (the same `grid_id` or `key` twice) are merged as the footers of several files are: field by field, a
  field they disagree on being unknown.
- The export writes it: `to_parquet(layout="normalized")` adds the grid table as one small Parquet file,
  `grids/grids.parquet`, next to `grid/` and `values/` (one row per `grid_id`, the entries of the footers, which are still
  written). `open_table(directory)` reads the footers as before and does not need `grids/`; `grids/` is not part of the
  data, so an export without it (from before) works, `pq.read_table(directory + "/values")` is unchanged, and a directory
  is still normalized when it has `grid/` and `values/`.
- `gribtoarrow.export_grids(path)` returns the grid table of any export (a long file or directory, a partitioned or
  normalized one, a dataset, or a table with the metadata in its schema) from its footers, ready to load into a database.
  A normalized export gives `grid_id`; a long one has `key` and no `grid_id`. An export without metadata gives an empty table.

### 3. The normalized layout from two queries

Matching a grid by the md5 of its coordinates needs the rows in the order they were written and exact float64
coordinates. A query guarantees neither (no `ORDER BY`, NUMERIC or float32 columns), so in a database the normalized
layout is the reliable one: `grid_id` and `point` say where each value belongs without comparing floats.

- `open_table(values=..., grid=..., grids=...)` (also `TableReader(values=..., grid=..., grids=...)`) takes the two
  parts of a normalized export as separate sources (`SELECT * FROM grid_points`, `SELECT * FROM values WHERE ...`), each
  anything table-like. `values=` and `grid=` go together and are keyword-only; mixing them with a positional source, or
  giving one without the other, is a `ValueError`. The results are those of the directory form. The rows of either
  table may come in any order (the grid table is sorted by `grid_id` and `point`, the values are put in the `point`
  order of their grid, and a point a field has no row for is null). A path or dataset is scanned for the columns it needs
  only; an in-memory table or a stream is read whole.
- A query result carries no footers, so give `grids=` for the shape and radius, and `identity_columns=True` at export for
  the run and the member (without them the member is null and `forecast_date` is the valid time, as for any table without
  metadata).

### 4. DuckDB users

The footer metadata of an export can be read in SQL with `parquet_kv_metadata()`, and the grid table loaded with
`read_parquet('export/grids/*.parquet')`. [Reading Parquet and Arrow tables](guide/tables.md) has a recipe: a DuckDB query passed to `open_table` with
`grids=`.

## Without any metadata

A table with no metadata and no `grids=` behaves as before: regular grids work fully; other grids support
`cells="centre"` only (`touched` / `fraction` raise a `ValueError` that points to `grid_shape=`); the radius is
`radius=` or 6371.229 km; `forecast_date` is the valid time and `modelNo` is null.
