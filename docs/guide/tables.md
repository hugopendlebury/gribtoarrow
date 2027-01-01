# Reading Parquet and Arrow tables

`TableReader` gives the spatial features to data that was already extracted: the long table of `to_table()` / `to_parquet()`,
read back from Parquet, a `pyarrow.dataset`, a table, a record batch reader or anything with `__arrow_c_stream__` (polars, DuckDB).
It has the interface of `GribReader` and `ZarrReader` (`where`, `with_locations` with every option, `with_shapes`, `map`,
`to_table`) and gives the same result schemas.

```python
import gribtoarrow

# a long table with Latitudes / Longitudes / Values (or latitude / longitude / value) and the columns that identify a field
r = gribtoarrow.TableReader("export/")  # a Parquet file or directory; or a Table, a Dataset, a RecordBatchReader ...
r.where(variable="2t", level=2).with_shapes("regions.shp", cells="centre").to_table()
r = gribtoarrow.TableReader("export/").with_locations(stations, nearest="valid", neighbours=4, interpolate="idw", local_time=True)
table = r.to_table()
```

Rows are grouped into fields by the identifying columns present (`message_id`, `shortName`, `parameterId`, `typeOfLevel`, `level`,
`step`, `datetime`, ...; `field_by=[...]` chooses them), in order of first appearance and in grid order. A regular lat / lon grid is
recovered from the distinct coordinates, so `cells="touched"` and `"fraction"` work on it. Any other grid (curvilinear, reduced,
cropped) has no structure in a table unless it is given one (see [Grid and message metadata](../table-metadata.md)): without it only
`cells="centre"` works and locations use the tolerance of an unstructured grid. The table of `to_table()` holds null for
points missing under a bitmap (or the replacement you chose with `missing=`: then `nearest="valid"` can not tell them from data,
so leave `missing="null"` for tables you will locate in). The input is read into memory, but only the columns the pipeline needs.

**Grid and message metadata.** `to_parquet` (every layout: long, `single_file`, partitioned, and `grid/` and `values/` of the
normalized layout) records two keys in the Parquet key-value metadata of every file it writes. The columns do not change; the
metadata is only in the footers, and costs a JSON object per file. Which features need which attribute, what survives a query
(DuckDB, polars, databases) and how query results carry them: [Grid and message metadata](../table-metadata.md).

| key | content |
|---|---|
| `gribtoarrow:grids` | JSON list, one entry per distinct grid of the messages in the file: `{"key", "gridType", "Ni", "Nj", "points", "radius_km"}`, plus `"grid_id"` in the normalized layout. `key` is an md5 of the grid's latitude / longitude columns as written, which is what `TableReader` computes from the rows it reads. `Ni` / `Nj` are the GRIB keys (null where the message has none: a reduced Gaussian grid has no `Ni`); the values of a message are in row-major `(Nj, Ni)` order when `Ni * Nj == points`. `radius_km` is the earth radius GRIB itself uses for the distances of that message (the `radius` key, else the mean of the earth's axes). |
| `gribtoarrow:messages` | JSON object `{message_id: {"forecast_date": ISO time, "modelNo": int, "radius_km": float}}`, for the files with a `message_id` column: the run and the member of each message, which `to_table()` does not have as columns (a key which is a column is not repeated), and the earth radius of the message. |

Nothing is recorded for a table of locations or shapes (`with_locations` / `with_shapes`) or of hexagons
(`h3_method="conservative"`), whose rows are not the grid. ZarrReader and TableReader exports record the same keys from their own
grid (`gridType` `"zarr"`, the shape and radius of the variable). Metadata is read from the footers of the files of a path or
dataset (no data page), or from the schema metadata of a table (`pq.read_table(file)` does not carry the footer's metadata into
its table, and `pq.read_table(directory)` may not: pass the path or a `pyarrow.dataset` to keep it).

`TableReader` uses it when present:

- **Shape.** A grid with an entry whose `Ni * Nj` is its number of points and which is not a regular lat / lon grid gets the shape
    `(Nj, Ni)`: `cells="touched"` / `"fraction"` work, and locations use the same 2-D domain tolerance as GRIB and Zarr (so points just
    outside a Lambert domain are no longer taken as inside). A regular grid keeps the axes recovered from its coordinates; the
    metadata never overrides them. GRIB itself uses another rule for some grids (for `rotated_ll`, 1.5 times the median spacing), so
    a location at the very edge of such a grid can still differ by a point.
- **`grid_shape=(nj, ni)`** (`TableReader` and `open_table`) gives the shape to a table without metadata (from a database, an
    in-memory `to_table()`, an export from an older version) for every grid of exactly `nj * ni` points that has no regular axes; it
    wins over the metadata. Two positive integers, else `ValueError`. The grid's points must be in row-major order, `ni` to a row.
- **Radius**, per field: `radius=` if given, else the `radius_km` of its message, else that of its grid, else 6371.229. Two
    messages on the same coordinates but another earth shape (`lambert_mixed_regular.grib` has them) each keep their own radius,
    so the distances are GRIB's for both; `radius=` is one value for every field.
- **Entries that disagree.** Files that say different things about the same grid (or message) are merged field by field: a
    field they disagree on is unknown (a shape: `grid_shape=` gives it; a radius: the default), the fields they agree on are kept.
    A malformed entry is ignored, never an error.
- **Run and member.** When the table has no `forecast_date` / `modelNo` column, the reference time and the member of each field
    come from `gribtoarrow:messages` by `message_id`, so the `forecast_date` and `modelNo` columns of the location and shape results
    are GRIB's (without metadata they are the valid time and null).

An export without metadata (written by an earlier version, or by anything else) behaves as before: `cells="touched"` raises a
`ValueError` that points to `grid_shape=`, the radius is `radius=` or 6371.229, `forecast_date` is the valid time and `modelNo` is null.

**Which columns are needed.** A table needs only the columns your pipeline uses, which `TableReader` learns from what you ask of it at
run time (not from your code). Every read needs a latitude and a longitude column; a value column is optional (without one the results
have no `value` column). Each operation adds its own:

| You call | The table needs |
|---|---|
| any read | latitude, longitude (`Latitudes` / `Longitudes` or `latitude` / `longitude`) |
| `with_locations(...)`, `with_shapes(...)` | nothing more |
| `with_locations(local_time=True)` | a valid time (`datetime` / `valid_time`) |
| `with_locations(nearest="valid")`, `interpolate=` | a value column |
| `where(level=2)` etc. | the column of that key (`shortName` / `variable`, `level`, `typeOfLevel` / `level_type`, `step`, `startStep`, `datetime` / `valid_time`, `forecast_date` / `reference_time`, `modelNo` / `member`, `parameterId`; any other name is a column of that name) |
| `to_parquet(partition_by=[...])`, `field_by=[...]`, `keep=[...]` | those columns |
| `variables={...}` (wide table) | the mapped columns, numeric, and no value column |

The schema (never the data) is checked when you configure the reader and again at the first read, and one `ValueError` lists everything
that is missing, which operation needs it, the accepted names and the columns the table has. `reader.check()` returns the same report
(`reader.check().missing`, `print(reader.check())`) without raising. Only the needed columns are scanned from Parquet, so a wide table
with columns you do not use costs nothing (`reader.columns_read` shows what was read).

`keep=["site", ...]` carries extra columns of the table into the results: `get_data` / `to_table` (after the value), and, for
`with_locations` / `with_shapes`, the columns of the grid point each row came from (after `value`, and `rank`; before the local time
columns). With `neighbours=` each row carries its own point's columns; `interpolate=` rejects `keep=` (a row is a mean of several
points). A name which is already a column of the result is a `ValueError`.

**Wide tables (one column per variable).** A table with a column for each variable (`t2m`, `u10`, ...) is read with an explicit mapping
of those columns to the fields they give; nothing is guessed. A string is the variable name; a dict gives any of `variable`,
`parameter_id`, `level`, `level_type`, `step`, `start_step`, `valid_time`, `reference_time`, `member`, `units`, which also satisfies
a `where(...)` or `local_time` that needs that role. Columns such as `step` or `datetime` that the table has still identify the fields.

```python
r = gribtoarrow.TableReader(
    "wide.parquet",  # latitude, longitude, valid_time, t2m, u10, note
    variables={
        "t2m": {"variable": "2t", "level": 2, "level_type": "heightAboveGround", "units": "K"},
        "u10": "10u",
    },
    keep=["note"],
)
r.where(variable="2t").with_locations(stations, local_time=True).to_table()
```

The results are those of the long table with one field per (group of rows, mapped column): `to_table()`, `with_locations(...)` and
`with_shapes(...)` of the wide table equal those of the long table `GribReader(...).to_table()` it was pivoted from (apart from
`message_id`, which is the position of the field). A mapped column must be numeric, and a table with a value column as well is
ambiguous (a `ValueError`). The data is not unpivoted into a long table: each field is a slice of its column.

**`open_table` and the normalized layout.** `gribtoarrow.open_table(source, **kwargs)` returns a `TableReader` for anything it accepts
(`kwargs` go to `TableReader`). `gribtoarrow.open("export/")` does the same for a Parquet file (`.parquet` / `.pq`) or a directory of
Parquet files, and `format="table"` forces it; what `open` does for GRIB and Zarr is unchanged.

A directory written by `to_parquet(layout="normalized")` (`grid/` and `values/`) is detected and read by a fast path: the grids come
from `grid/`, which is read once for its keys and coordinates (no geometry or H3 columns), and `values/` is scanned for the value,
the identifying columns and `grid_id` / `point` only, so no coordinate is read, hashed or joined per field. Each field's values are
put in the `point` order of its grid; a point the field has no row for is null. Everything else works as for a long table
(`where`, `keep=`, `check()`, locations, shapes, `map`) and gives the same results. `variables=` is for wide tables and is rejected.

```python
r = gribtoarrow.open_table("export/")  # normalized or long, the same calls
r.where(variable="2t").with_locations(stations, nearest="valid").to_table()
```

**Query results (DuckDB, polars, ADBC, any database).** A query returns a table without the footer metadata of the files, so the
grid and the message attributes travel as data. Three things make a query result as good as the export it came from:

- `to_table(identity_columns=True)` / `to_parquet(identity_columns=True)` (any reader) write `forecast_date` and `modelNo` as
    columns, after `datetime`, so runs and members stay apart in a database table, `where(forecast_date=..., modelNo=...)` works
    and `partition_by=["forecast_date"]` / `["modelNo"]` is possible. Off by default: the default schema is unchanged.
- A small **grid table**, one row per grid, passed as `grids=`: `grid_id` (int64), `key` (string, optional), `gridType`, `Ni`, `Nj`
    (int64, nullable) and `radius_km` (float64, nullable). `to_parquet(layout="normalized")` writes it under `grids/`,
    and `gribtoarrow.export_grids(path)` returns it for any export (long, partitioned or normalized), from the footers. It
    gives the shape and the earth radius back; the order of precedence is `grid_shape=` / `radius=`, then `grids=`, then the footers, then
    the defaults. A bad table (an unknown column, a wrong type, a negative radius) is a `ValueError` that names the column.
    A `Ni` x `Nj` which is not the number of points of a grid is ignored (no error; `cells="touched"` / `"fraction"` then
    raise the "no grid structure" error, which says so). A query result without a `message_id` column needs distinct
    identities: messages with the same identifying columns on one grid are refused with a `ValueError` (keep `message_id`
    or pass `field_by=`), never merged. For files whose messages use different earth shapes on the same grid, use the
    normalized layout for query results (each radius is its own `grid_id`), or pass `radius=`: a long export's grid table
    has no radius for such a grid and a query uses 6371.229 km.
- `open_table(values=..., grid=..., grids=...)` takes the two parts of a normalized export from two queries; each is anything
    table-like (a DuckDB relation, a polars DataFrame, an Arrow table, a path). In a database use the normalized layout: `grid_id` and `point` say
    where each value belongs, with no float comparison, and the rows may come in any order. A long table is matched to its `grids=` row by the md5
    of its coordinates, which needs the rows in the order they were written and exact float64 coordinates.

```python
import duckdb
import gribtoarrow

gribtoarrow.GribReader("gfs.grib2").to_parquet("export/", layout="normalized", identity_columns=True)  # values/, grid/, grids/

con = duckdb.connect()
values = con.sql("select * from read_parquet('export/values/**/*.parquet') where shortName = '2t' and step <= 24")
grid = con.sql("select * from read_parquet('export/grid/*.parquet')")                  # or a query: where the points are in a box
grids = con.sql("select * from read_parquet('export/grids/*.parquet')")                # Ni, Nj, radius_km of each grid
reader = gribtoarrow.open_table(values=values, grid=grid, grids=grids)
table = reader.with_shapes("regions.shp", cells="fraction").to_table()                 # same as on the export

# the footer metadata of the export is readable in SQL
con.sql("select file_name, key, value from parquet_kv_metadata('export/**/*.parquet')").show()
```

A database over ADBC gives Arrow tables (`fetch_arrow_table()`, or `fetch_record_batch()` for a stream), which `open_table` takes as
they are. Load the three tables once (`export/values/`, `export/grid/` and `gribtoarrow.export_grids("export/")`), then
(shown, not tested against a real database):

```python
with adbc_driver_postgresql.dbapi.connect(uri) as con, con.cursor() as cur:
    cur.execute("select * from grid_points")
    grid = cur.fetch_arrow_table()
    cur.execute("select * from forecast_values where short_name = '2t' order by grid_id, point")  # the ORDER BY is optional
    values = cur.fetch_record_batch()
    cur.execute("select * from grids")                       # grid_id, key, gridType, Ni, Nj, radius_km
    grids = cur.fetch_arrow_table()
reader = gribtoarrow.open_table(values=values, grid=grid, grids=grids)
```

(The column names of the tables are those of the export: `grid_id`, `point`, `Latitudes`, `Longitudes`, `Values`, and the identifying columns
of `to_table()`; a database that renames them needs `AS` in the query.) A long table works the same with
`open_table(query_result, grids=export_grids("export/"))`.

**Large inputs.** `where`, locations and the reading itself are pushed down to the scan, so a big export is not read whole:

- **`where` is a filter of the scan.** `where(variable="2t", valid_time=slice(a, b))` becomes a `pyarrow.dataset` filter on the columns
    which hold those properties (scalar, `None`, list / tuple / set, half-open `slice`, timezone aware datetimes as naive UTC, numbers
    whatever the stored type, dictionary columns, the v1 or legacy column names, raw keys such as `parameterId`). Parquet row groups
    that can not match are skipped, and with a hive partitioned export (`to_parquet(partition_by=...)`) the other directories are never
    opened. The per-field test of `where` still runs on what is read, so the filter can only read more than needed, never select
    differently; a condition it can not state exactly (a key which is not a column, `step_type`, a text for a number, a key the mapping of
    a wide table gives) is left to that test and reads everything. It is pushed only for the columns which identify the fields (the
    columns of `field_by`), because only those hold one value over the rows of a field, and not for a table which tells its fields apart
    by identity alone (no `message_id`, no `field_by=`), which is checked for repeated identities over all its rows. `reader.rows_read`,
    `reader.scans` and `reader.index_rows` show what was read, and `reader.windows_read` how many windows streaming passes read (0: the
    table was read whole).
- **Locations and shapes on a normalized export read only their points.** `to_table()` and `to_parquet()` (long layout, no H3) of
    `open_table("export/")` with `with_locations(...)` or `with_shapes(...)` read `grid/` (small) first, work out which points of each
    grid the results are made of (the nearest points, their candidates with `neighbours=` / `nearest="valid"` / `max_distance=`, the
    points of a shape for every `cells=`), and then read from `values/` only the rows of those points. A field which has none of them is
    still there, with null values. The results are the same as with the whole table; `rows_read` is a few rows per field instead of a
    whole grid. A whole-grid read (`field.get_data()`, iterating the fields, `to_table()` without locations) reads everything.
    The long layout has no such pushdown: the grid of a field *is* its coordinates (the md5 of all of them, the regular axes inferred
    from them), so every point of every field is needed; use the normalized layout for big inputs which you query at points.
- **Streaming.** A Parquet path or dataset of 10 million rows or more is read a window of fields at a time (about a million rows) when
    you iterate, `map` or `to_parquet`, instead of holding the table: a first pass reads the identifying columns to find the fields (and
    which rows are each field's), then each window of consecutive fields is read when it is reached, decoded by the consuming thread
    (so a slow consumer does not make the scan run ahead). Memory is a window plus the results you keep; `to_table()` still builds its
    whole result. `stream=True` forces it, `stream=False` forbids it, and each pass over a dataset reads it again. It needs the rows of
    a field to be contiguous (what `to_parquet` writes, and a query with `ORDER BY message_id`); otherwise the table is read whole as
    before. `TableField` objects keep their window alive, so `list(reader)` still holds everything.
- **One-shot inputs.** A `RecordBatchReader`, a scanner or an object with `__arrow_c_stream__` (a DuckDB relation, a polars frame) is
    read whole and kept, unless you say `stream=True` that its rows are grouped by field (`... ORDER BY message_id`). Then it is
    consumed in one pass, a window of fields at a time, and a second pass raises `RuntimeError` (it is gone). A stream which is not
    grouped raises a `ValueError` telling you to sort it. Without `stream=True` nothing changes: ungrouped streams work, and are read whole.

Still read in full: an in-memory table (it is filtered in memory, not streamed), `len(reader)` and `with_shapes(cells="touched" | "fraction")`
on a long table (they need the grids of every field, whatever `where` keeps; a normalized export reads one column of `values/` for
that), a long-layout table with locations, and any table whose fields are not contiguous. Corrupt rows of fields that `where` or the
points leave out are not read, so they raise nothing.
