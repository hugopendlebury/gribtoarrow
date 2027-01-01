# gribtoarrow

gribtoarrow is a Python module that reads files in the GRIB format (GRIdded Binary, GRIB1 and GRIB2) and returns the data as
[Apache Arrow](https://arrow.apache.org) tables.

Under the hood it uses the ECMWF [eccodes](https://confluence.ecmwf.int/display/ECC) library. eccodes is wrapped in C++17 and
exposed to Python with [nanobind](https://github.com/wjakob/nanobind). The data is built with a vendored copy of
[nanoarrow](https://arrow.apache.org/nanoarrow/) and handed over through the Arrow C data interface, so no Arrow C++ library is
linked and any pyarrow >= 14 works.

```python
from gribtoarrow import GribReader

for message in GribReader("forecast.grib2"):
    print(message.get_short_name(), message.get_step(), message.get_data().num_rows)
```

The API is snake_case and fully type hinted (the package ships `py.typed`). The older camelCase names (`getData`,
`withLocations`, `tryGetKey`, ...) are kept as aliases and keep working.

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

## Maps and rasters

`to_numpy_grid()`, `to_xarray()` and `to_geotiff()` give a message back as a 2-D grid, north up, for matplotlib / Cartopy,
xarray, GIS and tile servers. Regular, Gaussian and projected grids (Lambert, polar stereographic, ...) all work.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/docs/images/grid_maps_dark.png">
  <img alt="Two maps drawn from to_numpy_grid. Left: GFS 0.25 degree on a globe over the North Atlantic, the 250 hPa jet stream shaded in blues with 500 hPa geopotential height contours tracing troughs and ridges. Right: HRRR 3 km Lambert conformal 2 m temperature over the United States on a diverging blue to red scale, cold in the northern plains and Great Lakes, hot in the southwest deserts and Florida." src="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/docs/images/grid_maps.png">
</picture>

```python
for m in GribReader("gfs.t00z.pgrb2.0p25.f000"):
    if m.get_short_name() == "gh" and m.try_get_key("level") == 500:
        z, lat, lon = m.to_numpy_grid()          # (721, 1440), lat 90..-90, lon -180..180
        ax.contour(lon, lat, z / 10, transform=ccrs.PlateCarree())

m.to_xarray()                                    # CF DataArray: coords, units, time / step / level
m.to_geotiff("z500.tif", cog=True)               # Cloud Optimized GeoTIFF (regular lat/lon grids)
```

The script is [docs/examples/grid_maps.py](https://github.com/hugopendlebury/gribtoarrow/blob/main/docs/examples/grid_maps.py);
see [2-D grids](#2-d-grids-numpy) for the conventions.

The table output reaches GeoPandas too:

<p align="center">
  <img alt="A globe turning once while 2 m temperature from a 3 day GFS forecast plays hour by hour: cold air over Siberia and Canada, summer heat over Australia and South America, land warming each afternoon" src="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/docs/images/t2m_globe.gif" width="480">
</p>

Three days of hourly GFS 2 m temperature: 73 messages fetched from NOAA's open data with `from_url` (1 MB each, out of
500 MB files), written as GeoParquet with `geometry="point"`, and reprojected onto the globe by GeoPandas. The script is
[docs/examples/temperature_globe.py](https://github.com/hugopendlebury/gribtoarrow/blob/main/docs/examples/temperature_globe.py); the gribtoarrow part is:

```python
from gribtoarrow import GribReader

url = "https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.20261201/00/atmos/gfs.t00z.pgrb2.0p25.f024"
GribReader.from_url(url, where=r":TMP:2 m above ground:").to_parquet("t2m.parquet", single_file=True, geometry="point")

import geopandas as gpd
points = gpd.read_parquet("t2m.parquet")         # a GeoDataFrame: the grid points are geometry, CRS84
```

## Why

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

## Installing

    pip install gribtoarrow      # or: uv add gribtoarrow

The wheels bundle eccodes 2.41 (with its definitions embedded) and libaec, so eccodes does not need to be installed.

| | |
|---|---|
| Platforms | manylinux_2_28 x86_64 and aarch64 (glibc >= 2.28), macOS arm64 and x86_64, Windows x86_64 |
| Python | 3.10, 3.11, and a single `cp312-abi3` wheel that covers every CPython >= 3.12 |
| Runtime dependency | `pyarrow>=18`. Only its Python API is used, so any newer pyarrow works |

## Examples

### Read every message

```python
from gribtoarrow import GribReader

for message in GribReader("gfs.t00z.pgrb2.0p25.f000"):
    table = message.get_data()   # pyarrow Table: Latitudes, Longitudes, Values (float64; null where missing under a bitmap)
    print(
        message.get_grib_message_id(), message.get_edition_number(), message.get_short_name(),
        message.get_parameter_id(), message.get_step(), message.get_chrono_date(), table.num_rows,
    )
```

A message has getters for its common keys, plus generic access to any eccodes key:

```python
message.try_get_key("typeOfLevel")                    # 'surface'  (None if the key doesn't exist)
message.try_get_key("level")                          # 0          (int, float or str: the key's native type)
message.get_numeric_parameter_or_default("bitmapPresent", 0)
message.get_string_parameter_or_default("gridType", "unknown")
```

### Hand a message to polars, duckdb or pyarrow (zero copy)

A `GribMessage` implements the [Arrow PyCapsule protocol](https://arrow.apache.org/docs/format/CDataInterfacePyCapsules.html)
(`__arrow_c_stream__`), so the data of a message (the same as `get_data()`) can be given directly to any Arrow consumer:

```python
import duckdb
import polars as pl
import pyarrow as pa

pa.table(message)
pl.DataFrame(message)
duckdb.sql("select avg(Values) from message")
```

### Query a file lazily (polars, DuckDB)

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

### Filter by key before decoding

Only `get_data()` / `get_data_with_locations()` decode the values. Reading keys is cheap, so filter on keys first:

```python
two_metre_temperature = [
    m.get_data() for m in GribReader("gfs.grib2")
    if m.get_short_name() == "2t" and m.get_step() <= 24
]
```

### Values at locations (nearest grid point)

Pass a table with `lat` and `lon` columns: a pyarrow table, a polars DataFrame, anything exposing `__arrow_c_stream__`, or a
path to a CSV file. Any extra columns (here `name`) are passed through to the output.

```python
import polars as pl
from gribtoarrow import GribReader

locations = pl.DataFrame({
    "name": ["London", "Houston", "Denver"],
    "lat": [51.51, 29.76, 39.74],
    "lon": [-0.13, -95.37, 255.01],   # any longitude: wrapped to the same point (see "Latitude and longitude" below)
})

reader = GribReader("hrrr.t00z.wrfsfcf00.grib2").with_locations(locations)
df = pl.concat(pl.from_arrow(m.get_data_with_locations()) for m in reader)
```

Each row has the location's own columns (plus a `surrogate_key`), then `parameterId`, `modelNo`, `forecast_date`, `datetime`,
the `distance` (km) to the chosen grid point, `nearestlatitude`, `nearestlongitude` and `value`. On the HRRR file above, London
is outside the HRRR grid, so it is dropped.

### Browse a table in the terminal

```python
ds = gribtoarrow.open("forecast.grib2")
ds.browse()        # scroll, filter ("/": level > 500 and shortName == 't') and sort ("s" / "S") millions of rows
                   # "c" picks the columns, "H" hides one, "[" / "]" move it; ds.browse(columns=["Values"]) starts with a few
```

```
pip install 'gribtoarrow[tui]'
gribtoarrow view forecast.grib2 --values --filter "Values > 280" --columns shortName,Values
```

See [docs/browsing.md](docs/browsing.md) for the filter syntax, the keys, `TableView` and the notebook widget (`gribtoarrow[notebook]`).

### Latitude and longitude

One rule normalises the coordinates you pass in, `gribtoarrow.normalise_lonlat`. `with_locations` (GRIB and Zarr), the
`local_time` lookup and the representative point of a shape (`if_empty="nearest"`) all use it, so the same place finds the same
grid point whichever convention it is written in.

```python
from gribtoarrow import normalise_lonlat

lat, lon = normalise_lonlat([51.5, "-33.9", None], [359.87, 180, 10])        # default: lon in [-180, 180)
lat, lon = normalise_lonlat(lats, lons, lon_range="0..360", invalid_lat="clamp")
```

- **Longitude** wraps into a half open range: `lon_range="-180..180"` (the default, as GeoArrow and CRS84 use) is [-180, 180),
  and `"0..360"` (as many GRIB grids) is [0, 360). A point exactly on the antimeridian is therefore **-180** by default (180
  becomes -180) and 360 becomes 0 in `"0..360"`. A longitude already inside the range is returned unchanged; -0.13 and 359.87
  are the same point.
- **Latitude** outside [-90, 90] follows `invalid_lat`: `"raise"` (the default) raises `ValueError` with the count and the first
  bad value, `"clamp"` moves it to +-90, `"null"` makes it null.
- **Null stays null and NaN stays NaN**, for both; NaN never counts as out of range. An infinite longitude becomes NaN.
- Input can be Arrow arrays or chunked arrays or plain sequences; integers, float32 and numeric strings are converted to float64
  (a string that is not a number raises `ValueError`). The result is two float64 Arrow arrays. It needs only pyarrow, not numpy.

In `with_locations` the lookups use the normalised values, but the `lat` / `lon` columns you passed come back as you gave
them. A location whose latitude is outside [-90, 90] (a bad row, or a table in another coordinate system) follows
`with_locations(..., invalid_lat=...)`:

| `invalid_lat` | the location |
| --- | --- |
| `"drop"` (default) | finds no grid point, so it has no rows, like a location outside the grid |
| `"raise"` | `with_locations` raises `ValueError` with how many there are and the first one |
| `"clamp"` | is looked up at +-90 (its `lat` column keeps your value) |

`ZarrReader.extract_points` takes the same option.

#### Output longitudes

Every longitude of a grid point that the library returns (`Longitudes`, `nearestlongitude`, the `longitude` of shapes; the
`v1` `longitude`) is in **[-180, 180)** by default, by the same rule, whatever the file uses. GRIB2 can only store 0..360 (the
field is unsigned), GRIB1 and most Zarr stores use -180..180, so the convention otherwise depended on the file. The lookups
(nearest point, bounding box, shapes) still run on the coordinates as stored, since they give positions in the data array:
only the output columns change, and their values are computed once per grid. They are kept with the grid's coordinates
and freed with the reader. A grid already in range (GRIB1, ECMWF open data) isn't copied.

| `longitudes=` | the longitude of the grid point |
| --- | --- |
| `"normalised"` (default) | in [-180, 180) |
| `"file"` | as the file stores it (0..360 for most GRIB2 grids): the output of earlier releases |
| `"both"` | normalised, plus the file's value in a column right after it: `FileLongitudes` (`get_data`), `nearestfilelongitude` (locations), `file_longitude` (shapes); `file_longitude` everywhere with `names="v1"` |

```python
import gribtoarrow as gta

message.get_data(longitudes="both")         # per call: get_data*, to_table, to_parquet, extract_points, extract_shapes, wind
gta.set_longitudes("file")                  # or for the whole process
with gta.longitudes("normalised"):          # or for a block (restores the previous setting)
    ...
```

Latitudes are never changed: GRIB stores them signed, -90..90, in both editions (rotated and projected grids come back
as true latitudes from ecCodes), and CF requires the same of Zarr. The columns of your locations (`lat`, `lon`, ...) are never
changed either, and the `geometry` column is always in [-180, 180), as GeoArrow and map tools expect. With `"both"`, a column of
yours with the name of the file column raises `ValueError`. With `layout="normalized"` the longitudes are in `grid/`.

A Zarr latitude coordinate that is not a latitude in degrees north raises `ValueError` rather than giving wrong points: units
`radians`, a colatitude (in its name, `standard_name` or `long_name`), a rotated pole `grid_latitude`, or values outside
[-90, 90]. Pass the true coordinates with `ZarrReader(..., coords={"latitude": ..., "longitude": ...})` (flat, in the C order
of the grid's dimensions) to read such a store.

### Station helpers

The nearest grid point is often the wrong one for a station: a coastal station whose nearest cell is land in a sea only
field, or a station between grid points. These options go with `with_locations`, on GRIB and Zarr alike (`ZarrReader.extract_points`
takes the same arguments). These helpers are inspired by polarsgeotools (https://github.com/hugopendlebury/polarsgeotools).

| Option | Default | What it does |
|---|---|---|
| `nearest="valid"` | `"cell"` | the nearest grid point **that has a value**, not the nearest one |
| `max_distance=km` | none (75 km for `"valid"`) | grid points farther away are never used; a location inside the grid with none gets a row with null values (a location outside the grid gets no row) |
| `neighbours=k` | 1 | the k nearest grid points, one row each, with a `rank` column (1 is the nearest) |
| `interpolate="idw"` | none | one row per location: the inverse distance weighted mean (weights `1 / distance ** 2`) of its neighbours that have a value; if all are masked, a null value at the nearest one (a masked point) |
| `interpolate="bilinear"` | none | one row per location: interpolated between the corners of the grid cell around it, on lat / lon and Gaussian grids (see below) |
| `local_time=True` | `False` | adds `timezone` and `local_datetime` columns |

`nearest="valid"` takes the value of the nearest of the 48 nearest grid points (or of `neighbours` points, if that is more)
that has a value, within `max_distance`. It is evaluated per field, as the masks of two fields can differ. The
[masked field](tests/missing_values.grib) below has about 30% of its grid points missing, and the nearest cell of this station is one of them.

```python
import polars as pl
from gribtoarrow import GribReader

stations = pl.DataFrame({"name": ["coastal station"], "lat": [51.05], "lon": [2.55]})

reader = GribReader("tests/missing_values.grib").with_locations(stations, nearest="valid")
df = pl.concat(pl.from_arrow(m.get_data_with_locations()) for m in reader)
# value is the nearest sea cell (about 15 km away), where the default nearest="cell" gives null
```

Several neighbours, and inverse distance weighting (`interpolate="idw"` needs `neighbours >= 2`; a neighbour at distance 0 gives
its own value, and a neighbour with no value is left out):

```python
import polars as pl
from gribtoarrow import GribReader

cities = pl.DataFrame({"name": ["London", "Houston"], "lat": [51.51, 29.76], "lon": [-0.13, -95.37]})

by_rank = GribReader("tests/ecmwfaifs0h.grib").with_locations(cities, neighbours=4)
idw = GribReader("tests/ecmwfaifs0h.grib").with_locations(cities, neighbours=4, interpolate="idw")
```

`by_rank` has 4 rows per city and `rank` as its last column. `idw` has one row per city and no `rank`.

Bilinear interpolation is linear in longitude along the grid rows either side of the location, then linear in latitude between them,
so a field that is linear in latitude and longitude is reproduced exactly, which inverse distance weighting does not do:

```python
bilinear = GribReader("tests/ecmwfaifs0h.grib").with_locations(cities, interpolate="bilinear")
```

- **Grids:** regular and reduced lat / lon and Gaussian grids, in GRIB, Zarr and tables. Projected (Lambert, polar stereographic),
  rotated and unstructured grids raise `ValueError`: use `interpolate="idw"` there.
- **Missing corners:** the value is null if a corner is masked. With `nearest="valid"` it is the weighted mean of the corners that have
  a value, and null if none has. A corner with no weight (the location is on the edge of its cell) does not count.
- **Edges:** a global grid has no edge in longitude, also across the antimeridian. A location inside the bounds of the grid with no cell
  around it, such as in a gap of a filtered table, gets a row with null values. Poleward of the
  last row of a global grid without a row at the pole (Gaussian grids), the value is that of the last row at the location's longitude.
- `distance`, `nearestlatitude` and `nearestlongitude` describe the nearest corner used. `neighbours` and `max_distance` do not apply.

Local time: `local_time=True` appends `timezone` (the IANA name of the zone of the location, e.g. `Europe/London`, or an
`Etc/GMT` zone at sea; null if there is none) and `local_datetime` (the row's UTC `datetime` as naive wall time in that zone).
The zone is looked up once per location. It needs the optional dependency tzfpy:

    pip install "gribtoarrow[timezones]"

```python
import polars as pl
from gribtoarrow import GribReader

cities = pl.DataFrame({"name": ["London", "Houston"], "lat": [51.51, 29.76], "lon": [-0.13, -95.37]})
reader = GribReader("tests/ecmwfaifs0h.grib").with_locations(cities, local_time=True)
# 2024-03-17 18:00 UTC is 13:00 in Houston (America/Chicago, CDT) and 18:00 in London (Europe/London, GMT)
```

Without tzfpy, `local_time=True` raises ImportError. The helpers are also available on their own:

```python
import pyarrow as pa
from datetime import datetime
from gribtoarrow import timezones

names = timezones.lookup([51.5054, 40.7128], [0.0235, -74.006])   # ['Europe/London', 'America/New_York'] (needs tzfpy)
utc = pa.array([datetime(2024, 7, 1, 9), datetime(2024, 7, 1, 9)], pa.timestamp("s"))
local = timezones.to_local(utc, names)                           # naive wall times: 10:00 in London, 05:00 in New York
```

`timezones.lookup` returns null for coordinates out of range, and for points no zone covers. `timezones.to_local` needs
only pyarrow. Its `tz` is one zone name, or an array of names with one name per timestamp.

Windows has no timezone database that pyarrow can use, so the wheel carries the IANA one (tzdata 2025b, in
`gribtoarrow/_tzdata`) and points pyarrow at it when `gribtoarrow` is imported. To use a newer one, call
`pyarrow.set_timezone_db_path(path)` before the first conversion.

Timezone rules change a few times a year, so a Windows conversion can be wrong for a zone whose rules changed after the
bundled release. `timezones.bundled_tzdata_version()` tells you which release you have, and a monthly workflow
(`.github/workflows/update-tzdata.yml`) proposes the latest one, so new gribtoarrow releases carry a recent one. Linux and macOS use
the operating system's database and are not affected.

For a point set of your own, `NearestIndex.query_k` finds the k nearest grid points of each query, within `max_distance`
km, on the sphere (the same distances as the nearest point):

```python
import pyarrow as pa
from gribtoarrow import GribReader, NearestIndex

grid = next(iter(GribReader("tests/ecmwfaifs0h.grib"))).get_data()
index = NearestIndex(grid["Latitudes"].combine_chunks(), grid["Longitudes"].combine_chunks())
rows = pa.table(index.query_k(pa.array([51.51]), pa.array([-0.13]), 3, 75.0))
# columns: query (position of the point), rank (0 is the nearest), index (position in the grid), distance (km)
```

### Selecting regions with shapes

`with_shapes` selects the grid points inside polygons, instead of the whole grid: a country, a catchment or a box. The
result is long format, one row per (shape, grid point), so a regional mean is a single `group_by` (see the recipe below).

Shapes can be given as:

| Input | Example | Needs |
|---|---|---|
| GeoJSON file, text or dict (Geometry, Feature or FeatureCollection) | `"regions.geojson"`, `{"type": "Polygon", ...}` | nothing |
| shapefile `.shp` or `.zip` | `"regions.shp"` | `pip install "gribtoarrow[shapes]"` (pyshp) |
| `{label: shape}` mapping | `{"Norway": geometry, "Sweden": geometry}` | nothing; the keys are the labels |
| any object with `__geo_interface__` | a shapely geometry, a GeoPandas GeoDataFrame | nothing |
| WKT or WKB | `"POLYGON((...))"`, bytes | shapely |
| a list of any of these | `[shape_a, shape_b]` | |

Only Polygon and MultiPolygon shapes are accepted. Coordinates are WGS84 longitude and latitude. A projected coordinate
system (in a .prj, or a GeoDataFrame's `crs`) is reprojected when pyproj is installed, otherwise it raises ValueError.

```python
from gribtoarrow import GribReader

reader = GribReader("tests/ecmwfaifs0h.grib").with_shapes(
    "tests/data/shapes/basic.geojson", label="name", properties=True
)
table = reader.to_table()
```

`label` is the name of a property holding the label of each shape, or one label per shape. By default it is the key of a
mapping, else the feature `id` (if every feature has one), else the position of the shape. Labels need not be unique,
`shape_id` is. `properties=True` passes all the properties of the shapes as columns, or `properties=["code"]` gives some of them.

The columns are:

| Column | Meaning |
|---|---|
| `shape_id` | `uint32`, the position of the shape in the input |
| `shape` | the label (dictionary encoded) |
| `fraction` | `float32`, only with `cells="fraction"`: the part of the cell inside the shape, placed after `shape` |
| the properties | only with `properties=` |
| `parameterId`, `modelNo`, `forecast_date`, `datetime` | as for `get_data_with_locations` (`parameterId` and `modelNo` are null for Zarr) |
| `latitude`, `longitude` | the grid point |
| `value` | null where missing; conversions applied |

The rows are ordered by `shape_id`, then by grid point. A point inside two shapes gives a row for each. A shape with no grid point
inside it (a small island) gets the grid point nearest to its representative point with `if_empty="nearest"` (the default),
so every shape appears in the result. `if_empty="skip"` drops it.

#### Which cells count as inside: `cells=`

`cells=` says which grid cells belong to a shape. The default is `"centre"`: a cell is inside when its centre, the grid point,
is inside the shape. `"touched"` and `"fraction"` need a grid with a 2-D layout (regular or Gaussian lat/lon, Lambert, polar
stereographic, or a 2-D Zarr grid); other grids raise ValueError, so use `"centre"` for them.

| `cells=` | A cell is in the shape when | Extra column | Other tools |
|---|---|---|---|
| `"centre"` (**default**) | its centre (the grid point) is inside the shape | none | regionmask (its default), rasterio with `all_touched=False` |
| `"touched"` | the cell and the shape overlap with positive area. A border cell belongs to every shape it overlaps | none | rasterio with `all_touched=True` |
| `"fraction"` | as `"touched"` | `fraction`: the exact share of the cell area inside the shape | exactextract, xESMF, xagg |

Under `"touched"` and `"fraction"` a border cell appears once in each shape it overlaps, so counting rows counts such cells more
than once. With `"fraction"` the fractions of a cell add up to 1 over a tiling of shapes, so the weighted mean below is exact.

The boundary rule for `"centre"`: a point exactly on an edge shared by two shapes belongs to exactly one of them. A tiling of
shapes (countries, say) never counts a grid point twice. Overlapping shapes do count a point twice, once per shape.

#### Zarr

`ZarrReader` has the same method, and `extract_shapes` is the batched form (like `extract_points`). Only the blocks holding the
grid points inside the shapes are read, for all the fields at once. It takes `variables=` and conditions on the fields, as `where` does:

```python
from gribtoarrow import ZarrReader

store = "tests/data/zarr/stores/era5_like_v2.zarr"
table = ZarrReader(store).extract_shapes("tests/data/shapes/basic.geojson", variables="2m_temperature", label="name")
```

#### Area-weighted mean

Grid points near the poles are close together, so a plain mean over the points is biased towards high latitudes. Weight each point
by cos(latitude), and by its `fraction` when there is one:

    mean = sum(value * f * cos(lat)) / sum(f * cos(lat))

with `f = 1` for `cells="centre"`. Drop the null values first: otherwise their weights stay in the denominator.

polars:

```python
import polars as pl
from gribtoarrow import GribReader

points = GribReader("tests/ecmwfaifs0h.grib").with_shapes(
    "tests/data/shapes/basic.geojson", label="name", cells="fraction"
).to_table()

w = pl.col("fraction") * pl.col("latitude").radians().cos()    # cells="centre": use pl.lit(1.0) for the fraction
means = (
    pl.from_arrow(points)
    .filter(pl.col("value").is_not_null())
    .group_by("message_id", "shape")
    .agg(((pl.col("value") * w).sum() / w.sum()).alias("mean"))
)
```

duckdb, on the same table:

```python
import duckdb
from gribtoarrow import GribReader

points = GribReader("tests/ecmwfaifs0h.grib").with_shapes(
    "tests/data/shapes/basic.geojson", label="name", cells="fraction"
).to_table()

means = duckdb.sql("""
    select message_id, shape, sum(value * fraction * cos(radians(latitude))) / sum(fraction * cos(radians(latitude))) as mean
    from points
    where value is not null
    group by message_id, shape
    order by message_id, shape
""").arrow()
```

`with_shapes` and `with_locations` can not be combined on one reader: use one reader for each. Calling `with_shapes` again
replaces the shapes.

### Wind speed and direction

Wind comes as separate u / v fields (`10u` / `10v`, `u` / `v`, `UGRD` / `VGRD`, Zarr `10m_u_component_of_wind` / ...).
`gribtoarrow.wind` pairs them (same grid point, level, time, step and ensemble member) and adds `wind_speed` and
`wind_direction` (meteorological: where the wind comes **from**, degrees clockwise from north in [0, 360), calm is 0):

```python
import gribtoarrow as gta

table = gta.wind(gta.open("forecast.grib2"))                          # 10u / 10v, whole grid
table = gta.wind(gta.open("forecast.grib2").with_locations(stations), keep_components=True)
table = gta.wind(gta.open("forecast.grib2").where(level=[850, 500]), "u", "v")   # per isobaric level
speed, direction = gta.wind_from_components(u_array, v_array)         # just the maths
u_e, v_e = gta.rotate_wind(u, v, lats, lons, message)                 # grid-relative -> east / north
for pair in gta.wind_fields(reader):                                  # one table per u/v pair, e.g. for Parquet
    ...
```

It also takes a `to_table()` result, with whole fields, locations or shapes. With a reader the pairs are streamed:
the memory held is the unmatched fields (about one when u and v are adjacent in the file), so use `wind_fields` and
write each table out for huge files.

Winds relative to the grid (`uvRelativeToGrid=1`, or bit 8 of `resolutionAndComponentFlags`; HRRR and NAM are Lambert) are
rotated to east / north before the speed and direction are computed, on Lambert, polar stereographic and rotated lat/lon
grids (Mercator needs no rotation). With `keep_components=True` the `u` and `v` returned are the earth-relative ones. A
location uses the angle of its nearest grid point; `interpolate="idw"` values are rotated after interpolation (negligible
error). Other projections with grid-relative winds, and a missing projection key, raise a `ValueError`. A `pyarrow.Table`
passed to `wind` and Zarr input are not rotated (they carry no projection keys): if their winds are grid-relative, use
`gta.rotate_wind(u, v, latitudes, longitudes, grid)`, where `grid` is a GRIB message or a dict of its keys (e.g.
`{"gridType": "lambert", "LoVInDegrees": 262.5, "Latin1InDegrees": 38.5, "Latin2InDegrees": 38.5}`).

### Accumulations, time means and extremes

Precipitation, radiation and other accumulated fields cover a window of the run (`start_step` .. `step`; the `startStep` and
`step` columns), and producers choose different windows:

- ECMWF accumulates from the start of the run (`0-1, 0-2, ...`).
- GFS and GEFS accumulate in 6 hour buckets (`0-3, 0-6, 6-9, 6-12`), one file per step.
- HRRR has both run totals and hourly windows in one file.

`with_derived` adds the amount in each window to what a reader yields, whatever the source stores:

```python
import gribtoarrow as gta

reader = gta.open("gfs.t00z.pgrb2.0p25.f012").with_derived(gta.deaccumulated("tp"))
for field in reader:              # ... tp 6-12 (the file's message), then tp 9-12 (derived), ...
    print(field.variable, field.start_step, field.step, getattr(field, "derived", False))

reader.to_parquet("out/")         # the messages and the derived fields together, streamed

gta.open("ecmwf.grib2").with_derived(
    gta.deaccumulated("tp", interval=6),                       # 0-6, 6-12 ...
    gta.deaccumulated("tp", rate=True),                        # avg_tprate, kg m**-2 s**-1
    gta.averaged("tcc"),                                       # time-weighted means of avg fields
    gta.averaged("2t", interval=24, method="both"),            # daily avg_2t and midrange_2t (below)
    gta.combined_extremes("mx2t", interval=24),                # max of the max fields in each day
    original="drop",                                           # yield the derived fields in place of their inputs
).to_table()

hourly = gta.deaccumulate("ecmwf.grib2", "tp")                 # one table of the derived fields only
totals = gta.deaccumulate(["gfs.f003", "gfs.f006", "gfs.f009", "gfs.f012"], "tp", cumulative=True)
```

- **How it works.** When iteration starts, the reader reads the headers (by byte offset, decoding nothing) and plans
  each window as a sum of fields of the same variable, level, member, grid and run:
  - Within a bucket, each window minus the previous one is the amount between their ends: `value - lag(value)` on
    whole fields, which line up point by point.
  - The first window of a bucket is an amount already, and a window the file has (HRRR's `1-2`) is used directly.
- **Streaming.** Each derived field is yielded right after the message its window ends on. It decodes its inputs
  only when its data are asked for, through random access, so nothing is held between fields. `map`, `to_table` and
  `to_parquet` decode derived fields in parallel like any message, and locations, shapes and conversions apply.
- **One file per step.** A window needing a field this file lacks (GFS `f012` needs `6-9` from `f009`) looks in the
  same directory: GRIB files whose first message is of the same run and centre are scanned (their headers are cached),
  matched by metadata rather than file name. The files of other runs are ignored. `search="file"` keeps to this file;
  `search=[paths]` names the files to use.
- **Remote files (`from_url`).** The headers come from the index, so a window's other fields are found without
  downloading anything else:
  - The rest of the file's index is searched first: `where=` may select only the `6-12` bucket, and the `6-9` row
    of the same variable and level is fetched by range when needed.
  - `search=` names other URLs, or a pattern with `{step}` (`".../gfs.t00z.pgrb2.0p25.f{step:03d}"`) for one file
    per step. Only their indexes are read, and only the rows of the same run, variable, level and member are
    fetched. Steps that were not published are gaps.
  - NCEP `.idx` files give each field's window (`6-9 hour acc fcst`); with an ECMWF `.index` the rows of the same
    `param` are fetched and their windows read from the GRIB headers.

  ```python
  url = "https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.20261208/00/atmos/gfs.t00z.pgrb2.0p25.f012"
  reader = gta.GribReader.from_url(url, where={"variable": "APCP", "forecast": "6-12 hour acc fcst"})
  reader.with_derived(gta.deaccumulated("tp", interval=3), search=url.replace("f012", "f{step:03d}"))
  ```
- **Overlapping windows.** Files holding both run totals and buckets (HRRR, GFS 0.25°'s `0-12` next to `6-12`) are
  cut into the finest windows the fields give, each from the cheapest difference. Two fields with the same end count
  too: an HRRR file read alone gives its last hour (`5-6`), and `0-5` is `0-6` minus `5-6`. A window the source has
  whole (a run total for `cumulative=True`, a bucket for `interval=`) is used as it is rather than added up from
  shorter ones, whose packing errors would add up.
- **Gaps.** A difference is never taken across a missing step. A window which can't be computed raises when iteration
  starts, listing the missing windows; `on_gap="null"` yields it with null values and `on_gap="skip"` leaves it out.
  `deaccumulate([files])` also checks that the windows of all the files tile.
- **The derived fields:**
  - They have `derived = True`. Tables get a `derived` column (after `datetime`), and derived rows have a null
    `message_id`.
  - With `original="retain"` (the default), a window which is a message of the file (a GFS `0-3`) is yielded once, as
    the message.
  - They keep the `shortName` / `paramId` of the source, since the window says what they are, except rates (below).
    `short_name=`, `param_id=` and `units=` change them.
- **Rates.** `rate=True` divides each amount by its window. For the common accumulations it gives ecCodes'
  time-mean rate parameter, in that parameter's units: `tp` gives `avg_tprate` (235055) in kg m**-2 s**-1 (mm/s:
  a `tp` in m is x 1000), `ssrd` gives `avg_sdswrf` (235035) in W m**-2, `ewss` gives `avg_iews` in N m**-2. Their
  `stepType` is `avg`, as ecCodes has it.
  - **Which variables.** 43 accumulations: ECMWF water amounts in m (`tp`, `cp`, `lsp`, `sf`, `ro`, `e` ...), NCEP
    ones in kg m**-2 (`tp`, `acpcp`, `ncpcp` ...), energy in J m**-2 (`ssrd`, `strd`, `ssr`, `slhf`, `sshf`,
    `tisr` ...) and stresses. They are matched by `paramId`, which fixes the units, and listed in
    `gribtoarrow/_rates.py`. A test checks each name, unit and step type against the ecCodes the package is built
    with.
  - **Other variables** keep their name and give their units per hour (`X h**-1`).
  - **Names.** `short_name=` / `param_id=` / `units=` rename a rate but don't change its values.
  - `to_numpy_grid()`, `to_xarray()` and `to_geotiff()` work as for a message, laid out on the end field's grid. The
    window is in the attrs (`GRIB_startStep`, `GRIB_stepType`) and the GeoTIFF band tags, for messages too.
- **Missing points.** A point missing in any field of a window (a bitmap, e.g. a land / sea mask) is missing in the
  window, never the difference of two placeholders: `get_data()` and locations give null there, as for a message,
  and `to_numpy_grid()` gives NaN. A window whose fields all have the point stays
  known: with the point missing at step 4 only, `3-6` is `0-6` minus `0-3`. The `missing` setting replaces the nulls
  of the output only (`"file"` gives null: a window has no marker).
- **Negative amounts.** Packing noise makes small negative differences. With the default `clip_negative="auto"`
  these are set to 0 for variables which can't be negative (`tp`, `cp`, `sf`, `ssrd` ...), but not for fluxes such
  as `slhf`.
- **Means and extremes.** `averaged` works on `mean x window length`, so the GFS mean over 9-12 h is
  `(6 * avg(6-12) - 3 * avg(6-9)) / 3`. A max / min window can only be combined from the windows inside it, so
  `combined_extremes` needs `interval=` or `cumulative=True`.
- **Mean temperature (and other instantaneous variables).** `averaged` / `time_mean` give two kinds of mean;
  `method=` picks one or both:

  ```python
  daily = gta.time_mean("ecmwf.grib2", "2t", interval=24)                      # avg_2t: the time mean
  gfs = [f"gfs.t00z.pgrb2.0p25.f{step:03d}" for step in range(0, 25, 3)]
  daily = gta.time_mean(gfs, "2t", interval=24, method="midrange")              # midrange_2t: (max + min) / 2
  daily = gta.time_mean("ecmwf.grib2", "2t", interval=24, method="both")       # both, told apart by shortName
  ```

  - **`method="time"`** (the default) averages the instantaneous fields of a named variable (`2t` every hour) by
    the trapezoidal rule: each time between two steps counts the mean of their values, so uneven steps (hourly,
    then 3 hourly) weigh by the time they cover. The result is ecCodes' time-mean parameter where there is one
    (`2t` gives `avg_2t`, 228004; 23 variables, listed in `gribtoarrow/_means.py` and checked against ecCodes), in the
    same units, `stepType` `avg`. A window needs a field at its start and its end; a missing step inside it is
    bridged linearly.
  - **`method="midrange"`** gives `(max + min) / 2` of the variable's max and min fields over each window: for `2t`
    ECMWF `mx2t`, `mx2t3`, `mx2t6`, `mx2t24` with their `mn2t*`, and NCEP `tmax` / `tmin`. `extremes=("max name",
    "min name")` names them for another variable. Many climate records and degree-day calculations use this
    convention, and it is the only mean a source holding only max / min fields gives. It is not the time mean,
    though, and how far apart they are depends on the shape of the day's curve. It is named `midrange_<variable>`
    with a null `parameterId` (no ecCodes parameter is a midrange), `stepType` `midrange`.
  - **Days.** `interval=24` windows start at the run's start: UTC days for a 00 UTC run, not local days.
- **Degree days.** `degree_days("2t", kind="heating" | "cooling" | "both", base=18.0, base_units="degC" | "degF" | "K",
  method="time" | "midrange")` and `time_degree_days` / `time_degree_days_fields` turn each daily mean `T` into
  `max(0, base - T)` (heating) or `max(0, T - base)` (cooling), for every kind of source:

  ```python
  hdd = gta.time_degree_days("ecmwf.grib2", "2t", kind="heating")                             # hdd_2t, base 18 degC
  cdd = gta.time_degree_days(gfs, "2t", kind="cooling", base=65, base_units="degF", method="midrange")   # cdd_2t
  ```

  The windows must be exactly 24 hours (`interval=24` of hourly steps, the default), the mean is that of
  `method=` as above, and the source must be in K (a table or Parquet dataset has no units and is taken as K). The
  base is converted to K; `units` is `K day` (a K day is a degC day), or `degF day` for `base_units="degF"`, where the
  result is multiplied by 9/5. No ecCodes parameter is a degree day, so the fields are named `hdd_<variable>` /
  `cdd_<variable>` with a null `parameterId` and `stepType` `degree_days`. Degree days are per day: sum them for
  longer periods, as the `max(0, ...)` means the mean over a week does not give the week's degree days.
- **Zarr.** The other fields of a window are the same array at other lead times. When the store does not record where
  a window starts, `window="since_start"`, `"per_step"` or `"buckets:N"` says how it accumulates.
- **Tables.** `deaccumulate(table, "tp")` takes a `to_table()` result with the `startStep` column (several files
  concatenated is fine). Missing points are the nulls of the table, which `get_data()` and `to_table()` give
  under a bitmap. (A table you built yourself with a `missingValue` placeholder, e.g. 9999, has no bitmap to tell
  a placeholder from a value: make them null first.)
- **Parquet.** `deaccumulate("tp_dataset/", "tp")` (also `time_mean`, `time_extremes`) takes a file or directory
  written by `to_parquet`: any options, either layout (`normalized` gives `grid_id` / `point`: join `grid/` for the
  coordinates), and several `to_parquet` outputs under one directory (e.g. one per GFS step).
  - The fields are found from the row group statistics. Each window then reads only its fields' row groups (just
    values and coordinates for a field it subtracts), and a field is kept only until its last use: two at a time for
    a run total.
  - `deaccumulate` returns one table of every window, about as large as the dataset. To keep memory to a few
    fields, stream the windows with `deaccumulate_fields` (below).
  - As for tables, missing points are the nulls `to_parquet` wrote for points missing under a bitmap.
  - A DuckDB `lag()` version is in [docs/interoperability.md](docs/interoperability.md#recipes).
- **Streaming.** `deaccumulate_fields`, `time_mean_fields` and `time_extremes_fields` take the same arguments and
  yield one table per window, for sources whose result doesn't fit in memory:

  ```python
  import pyarrow.parquet as pq

  writer = None
  for table in gta.deaccumulate_fields("tp_dataset/", "tp"):       # or a reader, a list of files, a table
      writer = writer or pq.ParquetWriter("tp_hourly.parquet", table.schema)
      writer.write_table(table)
  writer.close()
  ```

  - **Memory.** Peak memory for 48 hourly windows of IFS 0.1° `tp`, written as above:

    | Source | Generator | Table function |
    |---|---|---|
    | Parquet | 2.4 GB | 8.6–8.9 GB (`pq.read_table` of the dataset alone: 7.4 GB) |
    | GRIB, 1 worker | 1.4 GB | |
    | GRIB, 4 workers | 2.8 GB | |

    With Parquet, a field is kept only until its last use (two at a time for a run total). With readers, what
    `map` decodes ahead (about `2 x max_workers` fields) is held.
  - **Errors.** A Parquet dataset or table is planned when the function is called, so a gap raises before anything
    is yielded. A step missing from a list of files is only known after the last file: it raises then, and the
    windows already yielded stay valid. With `on_gap="null"`, its null window comes last.
  - **Order.** Tables come in plan order (Parquet, table) or file order (readers).
- **Run totals labelled instantaneous.** For files that store run totals as instantaneous fields,
  `step_type="instant"` takes them as accumulated from the start of the run.

### Precipitation type and snowfall

Producers encode the precipitation type in two ways. ECMWF has one code field, `ptype` (paramId 260015, codes of GRIB2
code table 4.201: 0 none, 1 rain, 3 freezing rain, 5 snow, 6 wet snow, 7 mixture of rain and snow, 8 ice pellets, 11
drizzle, 12 freezing drizzle). GFS, GEFS and HRRR have four flags, `crain`, `csnow`, `cfrzr` and `cicep`, which can be
time averages over the window (`0-3` in GEFS) and so fractions. `gribtoarrow.precip_type` gives both on the scale of
code table 4.201, pairing the flags as `wind` pairs u and v (same grid point, level, time, step and member):

```python
import gribtoarrow as gta

types = gta.precip_type(gta.open("gep01.t00z.pgrb2a.0p50.f003"))      # columns ... precip_type, precip_type_name
types = gta.precip_type(gta.open("ecmwf.grib2"))                      # from ptype
types = gta.precip_type(reader.with_locations(stations), threshold=0.3, mixture=True)
types = gta.precip_type(table)                                        # a to_table() result
for part in gta.precip_type_fields(reader):                           # one table per time, e.g. for Parquet
    ...
```

- **Flags to a type.** A flag is *set* where it is at least `threshold` (default 0.5: the type was there for at
  least half of the window). When several are set the most severe wins: freezing rain (3), then ice pellets (8), then
  snow (5), then rain (1); none set is 0, "No precipitation". A lower threshold lets the rarer, more severe types
  win, and a higher one gives more 0s. With `mixture=True`, rain and snow set together (and nothing more severe)
  give 7, "Mixture of rain and snow", instead of snow. Pass `None` for a flag the source does not have
  (`ice_pellets=None`); the others must be there for every time. A null or NaN flag gives a null type.
- **From a code field.** The code is rounded and kept, with its name; 255 (missing), null and NaN give null, and a
  code outside the table keeps its number with a null name. Name another variable with `code=` (ECMWF's "most
  severe in the last 3 hours" parameters have their own names). `encoding="auto"` picks `ptype` or the flags
  whichever the source has and raises if it has both; `"code"` and `"flags"` choose.
- **Only precipitation type.** The flags do not tell a dry point from missing precipitation, and the type is not
  masked by the amount of precipitation: join the de-accumulated `tp` of the same window to mask it.
- **Sources.** Readers (streamed with `precip_type_fields`: the memory is the unmatched flags, about three) and tables.
  For Parquet, `pq.read_table` it (or `to_table`) first.

Snowfall is a water equivalent: ECMWF `sf` is in m of water equivalent, accumulated from the start of the run, and NCEP
snowfall in kg m**-2 (1 kg m**-2 is 1 mm of water), in buckets. De-accumulate it as any accumulation, and
`snow_depth` multiplies the amount by a snow-to-liquid ratio, 10 by default:

```python
sf = gta.open("ecmwf.grib2").with_derived(gta.deaccumulated("sf", interval=1), original="drop")   # m, hourly
depth = gta.snow_depth(sf)                                    # new snow in m: water equivalent x 10
depth = gta.snow_depth(sf, ratio=15)                          # a fixed ratio
depth = gta.snow_depth(sf, ratio="temperature")               # from 2t at the end of each window (see below)
rate = gta.open("ecmwf.grib2").with_derived(gta.deaccumulated("sf", interval=1, rate=True))   # kg m**-2 s**-1
ratio = gta.snow_to_liquid_ratio(t2m_kelvin)                  # just the maths
```

- **Units.** `deaccumulated("sf")` gives the amounts in the units of the source, and `with_conversions` does not apply
  to derived fields, so `snow_depth` converts: it takes the units of a reader's field (`m of water equivalent`,
  `kg m**-2`), of a table's `parameterId` (144: m; 228144: kg m**-2), or `water_units="m" | "kg m**-2" | "mm"`. The
  result is always in metres of snow. `rate=True` gives ecCodes' time-mean rate in kg m**-2 s**-1; an amount in mm
  is the amount of kg m**-2 as it is, or `1000 x` an ECMWF one in m.
- **The ratio.** Fixed (`ratio=10.0`, the rule of thumb of 10 cm of snow per cm of water) or `ratio="temperature"`:
  `1000 / (67.92 + 51.25 * exp(T / 2.59))` with `T` the air temperature in degC, at most 0 (Hedstrom and Pomeroy
  1998, the density of fresh snow). That is 8.4 at 0 degC, 13.3 at -5, 14.5 at -10 and 14.7 below -20: wet snow is
  denser than cold snow, but wind, humidity and the temperature aloft matter too. The temperature field (`2t`, set
  `temperature=` for another, `temperature_units="degC"`) is paired with the snowfall by time, step and member (not
  level: a snowfall is at the surface and the temperature at 2 m) and is the one at the *end* of the window, so use
  short windows.
- **Depth of new snow.** `snow_depth` is the depth of the snow that fell in the window, not the snow cover (`sde`),
  which settles and melts. The column is `snow_depth`, in m, with the columns of `to_table`.
- **Not included.** Snowfall from total precipitation times the snow fraction of the type fields, where a source has
  no snowfall field, is not implemented: it needs the windows of `tp` and of the type to line up.

### Humidity, temperature indices and potential temperature

`relative_humidity`, `dewpoint`, `wind_chill`, `heat_index`, `apparent_temperature`, `potential_temperature` and
`equivalent_potential_temperature` pair the fields they need as `wind` pairs u and v (same grid point, level, time, step
and member) and return one column, `relative_humidity` in %, or the variable's name in K, with the columns of `to_table`:

```python
import gribtoarrow as gta

rh = gta.relative_humidity(gta.open("ecmwf.grib2"))                        # from 2t and 2d
rh = gta.relative_humidity(reader, "t", specific_humidity="q")             # t and q on pressure levels
rh = gta.relative_humidity(reader, specific_humidity="2sh", pressure="sp") # 2 m q with the surface pressure
td = gta.dewpoint(gta.open("gep01.t00z.pgrb2a.0p50.f003"))                 # from 2t and 2r
td = gta.dewpoint(reader, "t", "r", phase="mixed")                         # pressure level r of ECMWF / NCEP
td = gta.dewpoint(reader, specific_humidity="q")                           # from q and the level's pressure
for part in gta.dewpoint_fields(reader, "t", "r", phase="mixed"):          # one table per level / time
    ...
es = gta.saturation_vapour_pressure(t_kelvin, phase="water")               # just the maths, in Pa
wc = gta.wind_chill(reader)                                                # from 2t, 10u and 10v
wc = gta.wind_chill(reader, wind_speed="10si")                             # from 2t and a wind speed field
hi = gta.heat_index(reader)                                                # from 2t and 2r
hi = gta.heat_index(reader, dewpoint="2d")                                 # from 2t and 2d
for part in gta.wind_chill_fields(reader): ...                             # one table per time / step / member
feels = gta.wind_chill_temperature(t_kelvin, speed_m_s)                    # the maths on arrays (K, m/s; K, %)
feels = gta.heat_index_temperature(t_kelvin, rh_percent)
at = gta.apparent_temperature(reader)                                      # Steadman, from 2t, 2r, 10u and 10v
at = gta.apparent_temperature(reader, method="nws", dewpoint="2d", wind_speed="10si")
theta = gta.potential_temperature(reader)                                  # from t and the level's pressure
theta = gta.potential_temperature(reader, "2t", pressure="sp")             # or a pressure field
theta_e = gta.equivalent_potential_temperature(reader, phase="mixed")      # from t and r (ECMWF / NCEP levels)
theta_e = gta.equivalent_potential_temperature(reader, specific_humidity="q")   # or dewpoint="d"
w = gta.mixing_ratio_from_specific_humidity(q)                             # arrays: kg/kg, and the inverse
q = gta.specific_humidity_from_mixing_ratio(w)
```

- **Formula.** The saturation vapour pressure is the IFS's (Tetens' form with Buck's coefficients, ECMWF IFS
  documentation Cy47r3 Part IV, 12.6.2): `611.21 * exp(a3 (T - 273.16) / (T - a4))` Pa, with `a3 = 17.502, a4 =
  32.19 K` over water and `22.587, -0.7 K` over ice. Against Murphy and Koop (2005) it is within 0.2 % over water
  from -20 to +40 degC (0.9 % for supercooled water at -40) and within 0.25 % over ice from -40 to 0 degC. `relative_humidity_from_dewpoint`, `dewpoint_from_relative_humidity` and
  `vapour_pressure_from_specific_humidity` are the maths on arrays.
- **Phase.** Relative humidity is relative to the saturation over water (`phase="water"`, the WMO definition and the
  default), over ice (`"ice"`) or of the IFS's mixed phase (`"mixed"`: water above 0 degC, ice below -23 degC, a
  quadratic blend between). ECMWF and NCEP compute their pressure level `r` with the mixed phase, so give
  `phase="mixed"` to turn it into a dewpoint. The dewpoint itself is always over water.
- **Specific humidity.** `specific_humidity="q"` uses `e = q p / (0.622 + 0.378 q)` (the IFS's `R_dry / R_vap`).
  `pressure="level"` (the default) takes the pressure from the level of `isobaricInhPa` / `isobaricInPa` fields
  (`pressure_units="hPa"` for a Zarr level coordinate with another name, e.g. ERA5's `level`). `pressure="sp"`
  takes it from a field, paired by time, step and member but not level, since `sp` is at the surface and `2sh` at 2 m.
- **Units.** Temperatures are in the units of a reader's fields (K for GRIB), or K for a table; `temperature_units=
  "degC"` changes it. Relative humidity is in %, specific humidity in kg kg**-1 and a pressure field in Pa (or
  `pressure_units="hPa"`).
- **Values.** Relative humidity is not clipped to 100: a dewpoint a little above the temperature (interpolated data)
  or saturation over ice gives more. A null or NaN input gives null, and so does a dewpoint of humidity 0 or less
  (slightly negative `q` occurs in model output).
- **Wind chill.** `wind_chill` is the JAG/TI index adopted by the NWS and Environment Canada in 2001 (Osczevski and
  Bluestein, 2005, *Bull. Amer. Meteor. Soc.* 86, 1453): `13.12 + 0.6215 T - 11.37 V^0.16 + 0.3965 T V^0.16`, with `T` in
  degC and `V` the 10 m wind in km/h (the formula assumes the wind at 10 m and the temperature at 2 m). It is defined
  only for `T <= 10 degC` and `V > 4.8 km/h`: the column is null elsewhere. The speed is `sqrt(u^2 + v^2)`, so a
  grid-relative wind needs no rotation; `wind_speed="10si"` takes a speed field instead (u and v are then not read). The
  temperature is paired with the wind by time, step and member, not level (2 m and 10 m, or `surface`).
- **Heat index.** `heat_index` is the NWS algorithm (Rothfusz, 1990, NWS SR 90-23, with the adjustments of
  <https://www.wpc.ncep.noaa.gov/html/heatindex_equation.shtml>), computed in degF: the simple formula `0.5 (T + 61 +
  1.2 (T - 68) + 0.094 RH)`, and where its mean with `T` is 80 degF or more, the Rothfusz regression, less `(13 - RH) / 4
  * sqrt((17 - |T - 95|) / 17)` for `RH < 13 %` and `80 <= T <= 112 degF`, plus `(RH - 85) / 10 * (87 - T) / 5` for
  `RH > 85 %` and `80 <= T <= 87 degF`. Unlike the wind chill it is never null for lack of a domain (below 80 degF the NWS
  uses the simple formula, which is close to the temperature), but it is meant for warm conditions: do not read it for
  cool weather. `dewpoint="2d"` gives the relative humidity from the dewpoint, over water, instead of reading `2r`.
- **Apparent temperature.** `method="steadman"` (the default) is Steadman's index (1994, *Aust. Meteor. Mag.* 43, 1-16) in
  the form of the Australian Bureau of Meteorology (shade, no radiation): `AT = Ta + 0.33 e - 0.70 ws - 4.00`, with `Ta`
  in degC, `ws` the 10 m wind in m/s and `e = RH / 100 * es(Ta)` the water vapour pressure in hPa. It is defined for every
  input. The BoM computes `es` as `6.105 exp(17.27 Ta / (237.7 + Ta))`; here it is the IFS's, which differs by less than
  0.5 % from -10 to +40 degC, at most 0.12 K in `AT`. `method="nws"` is the NWS / NDFD apparent temperature: the wind
  chill where `T <= 50 degF` and the wind is more than 3 mph, the heat index where `T >= 80 degF`, otherwise the air
  temperature (so the wind chill domain is that of `wind_chill`: 10 degC, 4.8 km/h; between 4.8 km/h and 3 mph the NWS
  gives the temperature). The temperature and humidity (2 m) are paired with the wind (10 m) by time, step and member, not
  level. `dewpoint="2d"` replaces the relative humidity (the humidity over water), `wind_speed="10si"` replaces u and v.
  The column is `apparent_temperature`, in K, null where an input is null or NaN. `apparent_temperature_from` is the maths on
  arrays. MetPy's `apparent_temperature` is the NWS one.
- **Mixing ratio.** `mixing_ratio_from_specific_humidity` (`w = q / (1 - q)`) and `specific_humidity_from_mixing_ratio`
  (`q = w / (1 + w)`) are array functions in kg/kg; null for null or NaN, and for `q >= 1` (or `w <= -1`), which is not
  physical. There is no table form: the equivalent potential temperature takes `specific_humidity=` directly.
- **Potential temperature.** `potential_temperature` is `T (100000 / p)^kappa` with `kappa = R_dry / cp_dry = 2/7`
  (the IFS's `cp_dry = 3.5 R_dry`) and a reference pressure of 1000 hPa. `pressure="level"` (the default) is the level of
  `isobaricInhPa` / `isobaricInPa` fields, or name a pressure field, e.g. `"sp"` with `"2t"` (paired without the level,
  as for the humidity). The column is `potential_temperature`, in K; null where the pressure is not positive.
- **Equivalent potential temperature.** `equivalent_potential_temperature` is Bolton's (1980, *Mon. Wea. Rev.* 108,
  1046-1053) equation 39, `T (1000 / p)^(0.2854 (1 - 0.28e-3 r)) exp((3.376 / T_L - 0.00254) r (1 + 0.81e-3 r))`, with `r`
  the mixing ratio in g/kg, `p` in hPa and the temperature of the lifting condensation level `T_L = 1 / (1 / (Td - 56) + ln(T /
  Td) / 800) + 56` (his equation 15). The humidity is one of the relative humidity (the default `"r"`, with `phase=`
  as for `dewpoint`), `dewpoint=` or `specific_humidity=`, all turned into a vapour pressure `e` and a dewpoint
  `Td` by the functions above, then `r = eps e / (p - e)`. Bolton's saturation vapour pressure is not used: the IFS's is,
  which changes the result by less than 0.1 K for realistic soundings compared with MetPy, which uses Bolton's own
  `es` and his equation 43 for the result; for hot saturated air at 500 hPa (300 K) it is 1 K. Bolton gives 0.3 K for
  the accuracy of equation 39. The column is `equivalent_potential_temperature`, in K; null where an input is null or the
  pressure is not above the vapour pressure. Dry air (a humidity of 0, or the slightly negative `q` of model output)
  gives equation 39 with a mixing ratio of 0, `T (1000 / p)^0.2854`.
- **Checked against MetPy** (dev only, not a dependency): the tests compare these functions with MetPy's when it is
  installed and skip without it. The differences are those of the saturation vapour pressure formulas: the dewpoint
  0.14 K, the relative humidity 0.2 % points, the equivalent potential temperature 0.07 K; the mixing ratio and the
  potential temperature agree to rounding, and so do the wind chill, the heat index (away from the 80 degF switch,
  where MetPy's differs by up to 0.7 K) and the NWS apparent temperature.
- **Not included.** The `reader.with_derived(...)` form of these variables, and the ecCodes `shortName` / `paramId` on
  the output, are to follow.

### Geometry for maps and GIS (GeoArrow, GeoParquet)

`geometry=` on `to_table`, `to_parquet`, `ZarrReader.extract_points` and `extract_shapes` appends a `geometry` column of
points, so map and GIS tools see geometry without any conversion. `to_parquet(geometry=...)` writes GeoParquet.

```python
from gribtoarrow import GribReader

table = GribReader("gfs.grib2").where(variable="2t").to_table(geometry="point")

import lonboard                               # about 1 million points on the GPU, no GeoPandas round trip
lonboard.viz(table)

GribReader("gfs.grib2").to_parquet("gfs_geo/", geometry="wkb")   # GeoParquet: QGIS, DuckDB spatial, GeoPandas, BigQuery
```

| `geometry=` | Column | GeoParquet | Use it for |
|---|---|---|---|
| `"point"` | GeoArrow `geoarrow.point`, `struct<x, y>` | 1.1, native `point` encoding | Arrow tools: lonboard, GeoPandas (`GeoDataFrame.from_arrow`), polars (an extension type). About 1 ms per million points |
| `"wkb"` | GeoArrow `geoarrow.wkb`, 21 bytes a point | 1.0, `WKB` encoding | Files that must open everywhere: GDAL / QGIS and DuckDB read it as geometry. About 50 ms per million points |
| `"polygon"` | GeoArrow `geoarrow.polygon`, `list<list<struct<x, y>>>`, the grid **cell** of each row | 1.1, native `polygon` encoding, `geometry_types: ["Polygon"]` | Drawing the grid itself as a choropleth (lonboard `PolygonLayer`, GeoPandas), cell by cell joins and areas |
| `"polygon_wkb"` | GeoArrow `geoarrow.wkb` of Polygons, 93 bytes a cell | 1.0, `WKB` encoding, `geometry_types: ["Polygon"]` | The same cells in files that must open everywhere (QGIS, DuckDB `ST_Area` / `ST_Intersects`) |

- With locations, `geometry_point=` chooses the point of each row: `"location"` (the default) is the location itself, such
  as the station (`lat` / `lon`); `"grid"` is the grid point its value came from (`nearestlatitude` / `nearestlongitude`).
  That is one point per rank with `neighbours=k`, the nearest one with `interpolate=`, and null where no grid point
  was within `max_distance`. Without locations every row is a grid point (`Latitudes` / `Longitudes`, or `latitude` /
  `longitude` for shapes), so the option has no effect.

  ```python
  reader = GribReader("gfs.grib2").with_locations(stations, neighbours=4)
  reader.to_table(geometry="point")                          # the stations
  reader.to_table(geometry="point", geometry_point="grid")   # the 4 grid points around each station
  ```
- The CRS is OGC:CRS84 (WGS84 longitude, latitude). Longitudes are in [-180, 180) in the geometry, so that 0..360 grids land
  where maps expect them, whatever `longitudes=` says for the coordinate columns (see "Output longitudes").
- A point is null when its latitude or longitude is null.
- With `layout="normalized"` the geometry is written once per grid, in `grid/`.
- **Grid cells** (`geometry="polygon"` / `"polygon_wkb"`): each row keeps its grid point and value, and the geometry is
  the polygon of its cell instead of the point. The cells are the bounds `with_shapes(cells="touched")` uses: the
  midpoints between neighbouring points, outer edges mirrored, latitudes clamped to +-90, so a global 0.25 degree grid
  tiles the sphere exactly. On a regular grid they are rectangles in longitude / latitude; on a projected grid (Lambert,
  polar stereographic) they are the skewed quadrilaterals through the mean of the 4 surrounding points, so cells that
  share an edge share the vertices of it. Rings are counter clockwise, 5 vertices, in OGC:CRS84.

  ```python
  cells = GribReader("era5.grib").where(variable="2t").to_table(geometry="polygon")
  lonboard.viz(cells)                               # or geopandas.GeoDataFrame.from_arrow(cells)
  GribReader("hrrr.grib2").to_parquet("hrrr_cells/", geometry="polygon_wkb")   # GeoParquet of cells
  ```

  Restrictions: the grid needs a 2-D layout (`Ni` x `Nj`), the same as `cells="touched"`, so reduced Gaussian and
  unstructured grids raise `ValueError`; and it can not be combined with `with_locations` / `with_shapes` (those rows are
  not the whole grid) or used on `ZarrReader`. Longitudes are wrapped as for points, each cell moving with its centre: a
  cell on the antimeridian reaches past +-180 (for example -180.125 to -179.875) instead of being split, which keeps the
  cells gap free and their areas right. Projection libraries wrap longitudes, so reproject those cells (the column of cells at +-180) with care: GeoPandas `to_crs` turns a cell reaching past -180 into one spanning the globe, so drop them first (`cells[(cells.bounds.minx >= -180) & (cells.bounds.maxx <= 180)]`). A cell that contains a geographic pole of a rotated grid is degenerate in
  longitude / latitude. The polygons are built once per grid and shared by its messages; for a table of your own use
  `gribtoarrow.geometry.add_cell_polygons(table, (nj, ni), "polygon")`. About 0.5 s per million cells.
- Only pyarrow is needed. The GeoArrow types travel as Arrow field metadata, and the GeoParquet `geo` entry is in the
  schema metadata of the table, so `pyarrow.parquet.write_table(table, ...)` writes GeoParquet too.
- For a table of your own, such as the result of `get_data()`, use `gribtoarrow.geometry.add_geometry(table, "point")`.

Checked with GeoPandas 1.2, lonboard 0.17, DuckDB 2.0 and GDAL 3.12: all read the `"wkb"` files and tables. GeoPandas and
lonboard also read `"point"`. DuckDB and GDAL 3.12 see the `"point"` encoding only as a struct of `x` and `y`, which is
also what they do with the same encoding written by GeoPandas.

### H3 hexagons

An [H3](https://h3geo.org) index is a `uint64` naming one hexagon of a hierarchical grid of the globe. A column of them lets
DuckDB, Databricks, Snowflake, BigQuery, Trino or ClickHouse aggregate, join and compare data from different model grids with
no geometry at all: `GROUP BY h3`, `JOIN ... ON a.h3 = b.h3`. The H3 C library is built into the wheel (nothing to install),
and every function works on whole Arrow arrays.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/docs/images/uk_rain_h3_dark.png">
  <img alt="Left: a map of the UK and Ireland made of H3 hexagons shaded in blues by mean daily precipitation in November 2026, from ECMWF IFS 24 hour forecasts. Right: the mean precipitation of the land hexagons by degree of longitude, from 10 degrees west to 2 degrees east." src="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/docs/images/uk_rain_h3.png">
</picture>

*Mean daily precipitation, November 2026 (1 to 30 Nov, all 30 days), from ECMWF's IFS 0.25 degree open data (00 UTC run, rain accumulated over the first 24 hours), on H3 resolution 5 hexagons. In these forecasts the west of Great Britain is wetter: the land hexagons west of 2.1 degrees W average 3.4 mm / day and those east of it 2.0 mm / day (2.9 against 1.9 between 51.5 and 54.5 N); Ireland averages 3.7. One month of 24 hour forecasts is a proxy for the weather, not an observed climatology.*

```python
from gribtoarrow import GribReader, h3

# A. index the points of the table (to_table, to_parquet, convert --h3-resolution); a new uint64 column `h3`, last
table = GribReader("ifs.grib2").to_table(h3_resolution=4)            # or "auto": one resolution per grid
GribReader("ifs.grib2").to_parquet("ifs_h3/", h3_resolution=4, names="v1")   # also for ZarrReader
h3.add_h3(my_table, 4)                                               # any table with latitude / longitude columns

# B. read the values at the centres of the hexagons: every dataset sampled this way has the same cells
cells = h3.cells_in_shapes("uk.geojson", 5)                          # shape_id, shape, h3 (polyfill)
table = GribReader("ifs.grib2").with_h3(cells["h3"]).to_table()      # or .with_h3("uk.geojson", 5) / method="bilinear"

# C. conservative: each hexagon gets the mean of the grid cells overlapping it, weighted by the overlap area
table = GribReader("ifs.grib2").to_table(h3_resolution=4, h3_method="conservative")   # a row per hexagon, with `coverage`
GribReader("ifs.grib2").to_parquet("ifs_h3/", h3_resolution=4, h3_method="conservative")   # convert --h3-method conservative
weights = h3.conservative_weights(message, 4)                        # h3, point_index, overlap_km2: apply them in SQL

h3.suggest_h3_resolution(0.25), h3.suggest_h3_resolution(0.25, method="sample")   # (4, 5)
h3.to_string(table["h3"])                                            # "85194ad3fffffff", for kepler.gl and BigQuery
```

| | A: point binning | B: `with_h3` sampling | C: `h3_method="conservative"` |
|---|---|---|---|
| a row is | a grid point (with its hexagon) | a hexagon (the value at its centre) | a hexagon (the area-weighted mean of the cells overlapping it) |
| use it for | any aggregate with `GROUP BY h3`, cheapest | joining datasets cell to cell; point-like quantities (temperature, wind) | quantities that are summed (precipitation, fluxes, emissions), or hexagons much coarser than the grid |
| conserves area-weighted totals | no | no | yes: `sum(value * coverage * area)` of the hexagons is `sum(value * area)` of the cells |
| cost | a lookup per point | a nearest point search per hexagon | the overlap weights of a grid are built once (seconds, see below), then milliseconds a message |

Which one? With **A** (point binning) several grid points fall into one hexagon and you aggregate them (`GROUP BY h3`);
it has no empty hexagons when the hexagon is at least about twice as large as the grid cell, so 0.25 degrees wants
resolution 4 (1,770 km2, about 3.7 grid points a hexagon) and 0.5 degrees resolution 3. With **B** (`with_h3`) every
hexagon gets one value and none are empty when the hexagon is no larger than the grid cell: resolution 5 (253 km2) for
0.25 degrees, 4 for 0.5. `suggest_h3_resolution(spacing_deg_or_message, method="bin" | "sample")` works this out from the
cell area. `with_h3(..., method="bilinear")` interpolates between the corners of the grid cell around the centre (lat / lon and
Gaussian grids), and `method="idw"` averages the four nearest grid points with inverse distance weights (any grid), as
`interpolate=` of `with_locations` does. Edge lengths and areas:

| resolution | mean edge | mean hexagon area |
|---|---|---|
| 3 | 69.0 km | 12,393 km2 |
| 4 | 26.1 km | 1,770 km2 |
| 5 | 9.9 km | 253 km2 |
| 6 | 3.7 km | 36 km2 |

**Conservative remapping (C).** Every grid cell is intersected with the hexagons that overlap it (on a sphere, in the gnomonic
projection of each cell, where the hexagon edges are straight), and a hexagon gets `sum(v * w) / sum(w)` over the cells with a value,
`w` being the area of the overlap. Columns of the table: the identifying columns of the message, `Latitudes` / `Longitudes`
(`latitude` / `longitude` with `names="v1"`: the centre of the hexagon), `Values`, `coverage` and `h3`; one row per hexagon
that overlaps the grid, sorted by `h3` within a message. `coverage` is the area of the cells with a value inside the hexagon
divided by the area of the hexagon: 1 inside the grid (to about 1e-10: it is not clamped, so that totals stay exact), less at the edge of a regional grid and wherever values are missing.
A hexagon whose cells are all missing has a null value and coverage 0. Summed over the hexagons,
`value * coverage * cell_area_km2(h3)` equals the sum of `value * cell area` over the cells (to better than 1e-9), so totals
are conserved; the areas are on a sphere of radius 6371.0088 km (`h3.cell_area_km2` gives the hexagons'). Use a hexagon
no smaller than the grid cell, else a hexagon holds a fraction of a cell and gets its value. `h3_resolution="auto"` works as
for point binning. It needs a grid with a 2-D layout (regular, rotated and projected grids, and Zarr grids; not reduced
Gaussian) and can not be combined with `with_locations`, `with_shapes`, `with_h3`, `geometry=` or `layout="normalized"`.
The weights of a grid are built once per reader (the last two grids are kept, about 160 MB for a global 0.25 degree grid at
resolution 5), and the build uses all cores. Timings on `tests/ecmwfaifs0h.grib` (global 0.25 degrees, 1440 x 721 cells), Apple M2 Pro, 10
cores (`scripts/bench_h3_conservative.py`):

| H3 resolution | hexagons | weights | memory | build (cold) | apply (per message) |
|---|---|---|---|---|---|
| 3 | 41,162 | 1,579,673 | 21 MB | 0.6 s | 3 ms |
| 4 | 288,122 | 2,650,550 | 43 MB | 1.0 s | 5 ms |
| 5 | 2,016,842 | 6,557,494 | 159 MB | 3.8 s | 17 ms |

```sql
-- DuckDB: INSTALL h3 FROM community; LOAD h3;
SELECT h3, avg(value) - 273.15 AS t2m_c, h3_cell_to_boundary_wkt(h3) AS hexagon
FROM 'ifs_h3/**/*.parquet' GROUP BY h3;

-- Databricks SQL: Spark reads a Parquet uint64 as decimal(20,0): H3 indexes fit a BIGINT, which its h3_* functions take
SELECT cast(h3 AS BIGINT) AS h3, avg(value) AS mean, h3_boundaryasgeojson(cast(h3 AS BIGINT)) AS hexagon
FROM parquet.`/data/ifs_h3/` GROUP BY 1;
```

**`h3_resolution="auto"`** picks the resolution of each distinct grid of a file from that grid's own cell size (worked out
once per grid): sized against the *largest* cell, because binning gaps appear first where cells are largest, which on a
latitude / longitude grid is the cell nearest the equator (global 0.25 degrees gives 4, 0.5 degrees 3), and from
`DxInMetres * DyInMetres` on projected grids (Lambert, polar stereographic, Mercator: a 50 km Lambert grid gives 3). A
rotated, reduced or unstructured GRIB grid has no spacing to read, so `"auto"` raises `ValueError` there: pass an integer.
A file with several grids therefore gets several resolutions in the one column, see below.

**Mixing resolutions.** An H3 index stores its resolution (`h3_get_resolution`), so one column can hold cells of different
resolutions, which is what `h3_resolution="auto"` gives for a file with several grids. But `=` joins and `GROUP BY h3` only
match cells of the *same* resolution: a resolution 5 cell of an IFS grid and the resolution 4 cell of a GFS grid that
contains it join zero rows on `a.h3 = b.h3`. To compare or combine datasets:

1. Index each dataset at the resolution that suits its grid (a coarse grid gets coarse hexagons) and keep the dataset name,
   or `h3_get_resolution(h3)`, in the table.
2. Bring both to the **coarser** common resolution with `h3_cell_to_parent` and aggregate there:
   `h3_cell_to_parent(a.h3, 4) = b.h3`. Going finer with `h3_cell_to_children` only duplicates values, and
   `h3_cell_to_parent` to a finer resolution returns NULL.
3. If datasets must join directly, cell to cell, give them one resolution with `with_h3` (B), which samples every dataset at
   the same hexagon centres.

Longitudes go through `normalise_lonlat`, so 0..360 grids and `-0.13` / `359.87` give the same cells; a latitude outside
[-90, 90] gives a null cell; with locations the cell of the *location* is used (`geometry_point` does not apply); with
`layout="normalized"` the column is written once per grid, in `grid/`. Not done yet: a conservative, area-weighted remap
of grid cells onto hexagons (the cell polygons of `geometry="polygon"` make it possible), which would remove the choice
between A and B; it is tracked as a follow-up. The figure above is `docs/examples/uk_rain_h3.py`: one month of ECMWF IFS
open data from the public `ecmwf-forecasts` bucket, one message a day by byte range, `with_h3` at resolution 5 and
`GROUP BY h3` in DuckDB.

### 2-D grids (numpy)

`to_numpy_grid()` returns the values of a `GribMessage` or `ZarrField` as a 2-D numpy array with its latitudes and
longitudes (`pip install gribtoarrow[grid]`).

```python
from gribtoarrow import GribReader

message = next(iter(GribReader("gfs.grib2")))
grid = message.to_numpy_grid()
values, lat, lon = grid             # also grid.values, grid.lat, grid.lon, grid.grid_type, grid.crs

import matplotlib.pyplot as plt
plt.pcolormesh(lon, lat, values)    # lat (ny,) and lon (nx,) for regular_ll / regular_gg, (ny, nx) for projected grids
```

`to_xarray()` returns a CF-style `xarray.DataArray` (`pip install gribtoarrow[xarray]`): dims `(latitude, longitude)`
for regular grids, `(y, x)` with 2-D `latitude` / `longitude` coords for projected ones, scalar coords `time`, `step`,
`valid_time` and the level, so fields `xr.concat` / `xr.merge`. `to_geotiff()` writes a float32 GeoTIFF or COG of a
`regular_ll` grid (`pip install gribtoarrow[geotiff]`); other grids raise `NotImplementedError`.

```python
da = message.to_xarray()            # name = shortName, attrs: units, long_name, standard_name, GRIB_paramId, crs_wkt
da.sel(latitude=51.5, longitude=-0.1, method="nearest")

message.to_geotiff("t2m.tif")       # EPSG:4326; band description = shortName, tags: paramId, units, level, step, ...
message.to_geotiff("t2m.tif", cog=True, compress="zstd", nodata=-9999.0)
```

- Row 0 is the northernmost row and column 0 the westernmost, whatever the scanning mode: image orientation, as
  `imshow(origin="upper")`, rasterio and GeoTIFF expect.
- Longitudes are in -180..180. A global 0..360 grid is rolled (the values too); a regional grid across the antimeridian keeps
  a continuous axis (170..190).
- Missing values are NaN. `crs` is the eccodes `projString` (None for Zarr).
- Supported: `regular_ll`, `regular_gg`, `lambert`, `polar_stereographic`, `mercator`, `lambert_azimuthal_equal_area`,
  `rotated_ll` and Zarr fields on a (y, x) grid. Reduced, unstructured and spectral grids raise `ValueError`.

### Column names

The output columns were named differently on each path. `names="v1"` makes them the same everywhere: `latitude`,
`longitude` and `value` are always **the grid point the value came from**. The columns of the locations you pass in
(`lat`, `lon` and any others) are never renamed.

| Path | Legacy names (the default for now) | `"v1"` |
|---|---|---|
| `get_data()`, `to_table()` (GRIB and Zarr) | `Latitudes`, `Longitudes`, `Values` | `latitude`, `longitude`, `value` |
| `with_locations`, `extract_points` | `lat`, `lon` (yours), `nearestlatitude`, `nearestlongitude`, `value` | `lat`, `lon` (yours), `latitude`, `longitude`, `value` |
| `with_shapes`, `extract_shapes` | `latitude`, `longitude`, `value` | the same |
| `to_parquet`, `wind` | as the table they write | `layout="normalized"` too: `grid/` has `latitude` / `longitude`, `values/` has `value` |

```python
import gribtoarrow as gta

reader = gta.open("forecast.grib2")
reader.to_table(names="v1")                 # per call: get_data, to_table, to_parquet, extract_points, extract_shapes, wind

gta.set_column_names("v1")                  # or for the whole process
with gta.column_names("v1"):                # or for a block (restores the previous setting)
    ...
gta.get_column_names()                      # "legacy" until you change it
```

A per-call `names=` overrides the setting. With `"v1"` a pass through column of your locations called `latitude` or
`longitude` would collide with the grid point columns, so it raises a `ValueError` naming the column: rename it first.
`message.__arrow_c_stream__` (the PyCapsule protocol) has no per-call argument, so it follows the setting. `wind` accepts tables with either set of
names (it renames only the result of a reader). `geometry=` on the readers works with either; for
`gribtoarrow.geometry.add_geometry` on a `"v1"` table of locations, which has `lat` / `lon` and `latitude` / `longitude`,
pass `latitude="lat", longitude="lon"` to use the locations (the default is then the grid point).

**Deprecation path:** `"legacy"` stays the default for now and nothing warns. The default will switch to `"v1"` in a
future release, so set `names` (or `set_column_names`) explicitly if you rely on a naming.

### Variable names

The same quantity has other names in other sources: `tp`, `APCP`, `total_precipitation`. `variable_names=` adds two columns
after `shortName`: `variable`, its name in the convention you choose, and `units`.

```python
ecmwf = gta.open("ecmwf.grib2").to_table(variable_names="canonical")
gfs = gta.open("gfs.grib2").to_table(variable_names="canonical")
```

| source | `shortName` | `variable` | `units` |
|---|---|---|---|
| ECMWF | `tp` | `total_precipitation` | `m` |
| GFS | `tp` | `total_precipitation` | `kg m**-2` |
| ARCO ERA5 (Zarr) | `2m_temperature` | `2m_temperature` | `K` |
| GFS | `2t` | `2m_temperature` | `K` |

| `variable_names` | `2t` | `tp` | |
|---|---|---|---|
| `"canonical"` | `2m_temperature` | `total_precipitation` | readable names, those of ERA5 where it has one |
| `"noaa"` | `TMP` | `APCP` | NCEP's, as in `.idx` files: without the height, so use `level` and `typeOfLevel` too |
| `"eccodes"` | `2t` | `tp` | the ecCodes `shortName`, for Zarr stores too |
| `{228: "rain", "2t": "temp"}` | `temp` | `rain` | your own, by `paramId` (which wins) or `shortName` |

- **No value is converted.** The units can differ behind one name (precipitation above: a factor of 1000), so look at `units`
  before you combine sources. It is null if unknown, and for values which `with_conversions` changed.
- **`shortName` is unchanged**, and `where(variable=...)` still takes the `shortName`.
- A variable the convention has no name for keeps its `shortName`, and one warning lists them. Many of HRRR's fields which
  ecCodes calls `unknown` have a `"noaa"` name.
- `to_parquet(partition_by=["variable"], variable_names="canonical")` partitions by these names.
- `scan_grib` and `grib_dataset` take it too, and a filter on `variable` or `units` decides which messages are decoded.
- It is a setting like the others (see "Settings"), off by default. On the command line:
  `gribtoarrow convert forecast.grib2 --variable-names canonical -o out.parquet`.
- `wind`, `deaccumulate` and the other functions which compute a new variable do not add the columns, and leave them out
  of their result if the table you give them has them. After a query (DuckDB, polars) they can't recognise the
  columns: drop `variable` and `units` first.

### Settings

Six settings have defaults you can change without touching every call:

| Setting | Values | Library default | Environment variable | Used by |
|---|---|---|---|---|
| `longitudes` | `"normalised"`, `"file"`, `"both"` | `"normalised"` | `GRIBTOARROW_LONGITUDES` | every table with a grid longitude (see "Output longitudes") |
| `names` | `"legacy"`, `"v1"` | `"legacy"` | `GRIBTOARROW_NAMES` | the column names (see "Column names") |
| `missing` | `"null"`, `"file"` or a number | `"null"` | `GRIBTOARROW_MISSING` | what a point missing under a GRIB bitmap holds in the tables (see "Missing points") |
| `variable_names` | `"off"`, `"eccodes"`, `"noaa"`, `"canonical"` or a mapping | `"off"` | `GRIBTOARROW_VARIABLE_NAMES` (not a mapping) | the `variable` and `units` columns of `to_table`, `to_parquet` and `extract_*` (see "Variable names") |
| `max_workers` | an integer >= 1 | automatic (CPUs, at most 32) | `GRIBTOARROW_MAX_WORKERS` | threads of `map`, `to_table`, `to_parquet` and the derived streams |
| `prefetch` | an integer >= 1 | `2 * max_workers` | `GRIBTOARROW_PREFETCH` | messages `map` keeps in flight |

Where a value comes from, highest precedence first:

1. the argument of the call: `reader.to_table(longitudes="file")`;
2. the reader's own setting: `gta.open(path, names="v1")`, `GribReader(path, longitudes="file")` (also `ZarrReader`,
   `from_bytes`, `from_url`, `from_ranges`). Every copy a reader makes (`where`, `with_*`, `extract_*`, the readers
   `with_derived` and the window functions open next to it) keeps it, and so do the messages and fields it hands out;
3. a `with gta.settings(...)` block, for the current thread or asyncio task only (the worker threads of `map` started
   inside the block see it);
4. the process wide `gta.set_defaults(...)` (`set_longitudes` and `set_column_names` are wrappers of it);
5. the environment variable, read once when `gribtoarrow` is imported (an empty value counts as unset; an invalid one
   raises `ValueError` at import, naming the variable);
6. the library default.

```python
import gribtoarrow as gta

gta.set_defaults(names="v1", max_workers=8)       # the whole process
with gta.settings(longitudes="file"):             # a block (this thread / task)
    table = gta.open("forecast.grib2").to_table()
reader = gta.open("forecast.grib2", names="legacy")   # this reader, whatever the process says
gta.get_defaults()   # {"names": Setting(value="v1", source="set_defaults"), ...}: the effective values and their source
```

`get_defaults()` gives the value a call without a reader would use, and where it came from: `"settings"` (a block),
`"set_defaults"`, `"env"` or `"default"`. `longitudes()` and `column_names()` are now blocks like `settings(...)`: per
thread, where they used to be process wide. The `gribtoarrow` command runs in the same process, so the environment
variables apply to it (`GRIBTOARROW_NAMES=v1 gribtoarrow convert ...`).

### Missing points

A point missing under a GRIB bitmap (a land / sea mask, say) is **null** in every table. The `missing` setting chooses what
the tables hold there instead:

- `"null"` (the default): null. Nothing extra is done: the output is as zero copy as it was.
- `"file"`: the field's own marker. For GRIB it is the message's `missingValue` (9999 unless the file says otherwise), read
  per message, so a file with different markers gives each its own. For Zarr it is the variable's `_FillValue` or
  `missing_value` attribute, as stored (in packed units if the variable has `scale_factor` / `add_offset`); a variable
  without one stays null. A `TableReader` has no marker, so `"file"` is the same as `"null"` there. Derived windows have none
  either (their output stays null).
- a number (`int` or `float`, finite, not a `bool`): that value, e.g. `missing=-999.0` or `missing=0`.

```python
table = gta.open("mask.grib").to_table(missing="file")        # one call
reader = GribReader("mask.grib", missing=-999.0)                # a reader, and what it makes
with gta.settings(missing=0): ...                                # a block;  GRIBTOARROW_MISSING=file  in the environment
```

It takes the same layers as the other settings (argument of the call, reader, `settings`, `set_defaults`, environment, in that
order). The call argument exists on `get_data`, `get_data_with_locations` and `get_data_in_shapes` of messages, fields and
derived fields, on `to_table` and `to_parquet`, and on `extract_points` / `extract_shapes`. The readers (`GribReader`,
`GribReader.from_bytes` / `from_url` / `from_ranges`, `ZarrReader`, `TableReader`) and `gta.open` take it as a reader
setting; the window functions (`deaccumulate`, `time_mean`, `time_extremes`, ...) follow the first reader's setting. The
columns it applies to are the value column (`Values`, or `value`). Rows of the locations and shapes tables whose location has no
grid point (nothing within `max_distance`) stay null: they are not missing points, they have no point. An
`interpolate="idw"` row whose neighbours are all masked is a missing point (at the nearest neighbour) and is replaced. `to_numpy_grid`,
`to_xarray` and `to_geotiff` are not affected (NaN, or your `nodata`), and neither are the computed columns of `wind_*`,
`precip_*` and the thermodynamic functions (their nulls are results, not marker values). Derived fields and windows are
computed with the points missing (a missing point stays missing) and the replacement is applied to their output only.

### Unit conversions

```python
import pyarrow as pa

conversions = pa.table({
    "parameterId":          [167,    228],     # 2 m temperature, total precipitation
    "addition_value":       [None,   None],
    "subtraction_value":    [273.15, None],    # Kelvin -> Celsius
    "multiplication_value": [None,   1000.0],  # m -> mm
    "division_value":       [None,   None],
    "ceiling_value":        [None,   None],
})
reader = GribReader("era5.grib").with_conversions(conversions)
```

The first non-null operation in a row is applied to every message with that `parameterId`.

### Read GRIB from memory

`GribReader.from_bytes` takes `bytes`, a `bytearray`, a `memoryview` or anything else with the buffer protocol: one or
several concatenated GRIB1 / GRIB2 messages. It behaves exactly like a reader of a file (locations, conversions, repeated
iteration, Arrow export). The bytes are copied, so the source can be changed or freed straight away. Empty or non-GRIB
bytes raise `GribException`.

```python
from gribtoarrow import GribReader

for message in GribReader.from_bytes(response.content):
    print(message.get_short_name(), message.get_data().num_rows)
```

### Read part of a remote file (byte ranges)

NOAA (GFS, HRRR, NAM ... on AWS open data) publishes a wgrib2 `.idx` next to every GRIB file, and ECMWF open data a
`.index`. They list the byte range of every message, so you can download just what you need. This reads 2 m temperature
from a 500 MB GFS file by fetching a single message of about 1 MB:

```python
from gribtoarrow import GribReader

url = "https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.20261201/00/atmos/gfs.t00z.pgrb2.0p25.f000"

# where: a regex on the raw .idx line (like `wgrib2 -match`) ...
reader = GribReader.from_url(url, where=r":TMP:2 m above ground:")
message = next(iter(reader))
print(message.get_short_name())          # 2t
table = message.get_data()               # Latitudes, Longitudes, Values

# ... a dict of column -> value or list of values ...
GribReader.from_url(url, where={"variable": ["UGRD", "VGRD"], "level": "10 m above ground"})

# ... or a function of the row
GribReader.from_url(url, where=lambda row: row["variable"] == "APCP" and row["level"] == "surface")
```

- `from_url(url, index=None, where=None, *, max_workers=8)` reads `url + ".idx"` by default. Pass `index=` (a URL, a path or
  the table from `gribtoarrow.read_index`) to use another one, such as an ECMWF `.index` file. Index rows are `message`,
  `offset`, `length`, `date`, `variable`, `level`, `forecast`, `extra` and `line` for wgrib2, and `offset`, `length` plus
  every JSON key (`param`, `levtype`, `step`, ...) for ECMWF.
- Selected ranges that touch are merged into one request, the rest are fetched concurrently, and the messages keep the
  index order. The transfer uses `urllib` with `Range` headers, so the server must answer `206 Partial Content`
  (anything else is a `RangeRequestError`).
- `GribReader.from_ranges(source, [(offset, length), ...])` is the lower level call. `source` is a URL, a local path or a
  seekable file object. Other schemes (`s3://` anonymous by default, `gs://`) work when the optional `fsspec` package is
  installed. It is never required.

```python
from gribtoarrow import read_index

index = read_index("https://noaa-hrrr-bdp-pds.s3.amazonaws.com/hrrr.20261201/conus/hrrr.t00z.wrfsfcf00.grib2.idx")
print(index.select(["message", "offset", "length", "variable", "level"]).slice(0, 3).to_pylist())
```

#### Compared with xarray

xarray + cfgrib can't do this on its own. cfgrib needs a local file, and it builds its own index by scanning the whole file
the first time it opens it. It can't use the `.idx` and can't read over HTTP or S3. The same request with xarray therefore
needs one of these:

```python
# 1. Download the whole file (~500 MB), then filter
import xarray as xr
ds = xr.open_dataset("gfs.t00z.pgrb2.0p25.f000", engine="cfgrib",
                     backend_kwargs={"filter_by_keys": {"shortName": "2t"}})

# 2. Herbie: reads the .idx, downloads the matching ranges to a local subset file, then opens it with cfgrib
from herbie import Herbie
ds = Herbie("2026-12-01 00:00", model="gfs", product="pgrb2.0p25", fxx=0).xarray(":TMP:2 m above ground:")

# 3. Kerchunk / VirtualiZarr: build a Zarr reference file for the GRIBs once, then
#    xr.open_dataset(refs, engine="zarr", ...) fetches each message's byte range lazily
```

| | `GribReader.from_url` | xarray + cfgrib | Herbie + xarray | Kerchunk / VirtualiZarr + xarray |
|---|---|---|---|---|
| Uses the `.idx` / `.index` | yes | no | yes | yes (when references are built from it) |
| Downloads only the selected messages | yes | no, the whole file | yes | yes, lazily |
| Temporary file on disk | no, in memory | the whole file | a subset file | no |
| Setup step | none | none | none | build and store references, per model run |
| Extra dependencies | none (stdlib `urllib`) | cfgrib | herbie, cfgrib | kerchunk or virtualizarr, fsspec, zarr |
| Result | Arrow tables, one row per grid point or location | labelled n-d arrays | labelled n-d arrays | lazy labelled n-d arrays (Dask) |
| Many files or runs as one dataset | no, one reader per file | via `open_mfdataset` | per call | yes, the main strength |

Use `from_url` to pull a few variables into tables for polars, duckdb or Parquet in one call. Use xarray with
Kerchunk/VirtualiZarr if you want a whole forecast archive as one lazy n-dimensional dataset. In both cases the
smallest piece you can download is a whole message, i.e. the full grid of one variable, level and time step.
For region or point-in-time-series access that is cheaper with data already stored as Zarr.

Measured against Herbie (GFS and HRRR on AWS, 1 to 12 messages, same 00z cycle): both download the same bytes, and
`from_url` was faster in the median in every scenario of a 5-repetition run (for example 2.1 s vs 3.5 s for one GFS message,
10.5 s vs 12.7 s for 12 messages), by skipping Herbie's existence checks, the subset file and the cfgrib open, and by fetching ranges
concurrently. The values are bit-identical after casting to float32 (cfgrib's default). The run was on a slow, noisy link
(2–5 Mbit/s), where the download dominates and runs of the same configuration varied 2–4x; for 12 HRRR messages the ranges of the two
tools overlapped, and in one repetition on a faster link Herbie was ahead (10.9 s vs 12.6 s). Most of the gap on small requests is
Herbie's fixed per-file overhead (about 1 s), so read it as a direction and not as a constant: see
[Remote subsetting: from_url vs Herbie](https://github.com/hugopendlebury/gribtoarrow/blob/main/benchmarks/RESULTS.md#remote-subsetting-from_url-vs-herbie).

### One API for GRIB and Zarr

`gribtoarrow.open()` chooses the reader from the source: a GRIB file (by its magic bytes or suffix), GRIB bytes, a GRIB URL
(read through the `.idx` next to it), or `gs://` / `s3://` paths, read from their public HTTPS endpoints. Each item is a `Field`,
one 2-D grid with its metadata, and `where`, `map`, `to_table` and `to_parquet` work the same whatever the source.

```python
from datetime import datetime
import gribtoarrow

field = next(iter(gribtoarrow.open("forecast.grib2")))
print(field.variable, field.level, field.level_type, field.valid_time, field.reference_time,
      field.step, field.member, field.units, field.grid_id)

selection = dict(variable="2t", level=2, level_type="heightAboveGround",
                 valid_time=slice(datetime(2024, 3, 17), datetime(2024, 3, 18)))
table = gribtoarrow.open("forecast.grib2").where(**selection).to_table()   # one row per grid point, with the message metadata
gribtoarrow.open("forecast.grib2").where(**selection).to_parquet("t2m_parquet/")
```

`where` is applied before decoding, so a message which is excluded costs no decoding. A `.idx`-based remote file only downloads
the selected messages: `gribtoarrow.open("https://.../gfs.t00z.pgrb2.0p25.f000", where={"variable": "TMP"})`.

`gribtoarrow.open()` also opens Zarr stores: a directory or a name ending in `.zarr`, or an `http(s)://`, `gs://` or `s3://` URL with a
`.zarr` path segment. It returns a `ZarrReader`, with the same `Field` interface (`variable`, `level`, `valid_time`, `reference_time`,
`step`, `start_step`, `step_type`, `member`, `units`, `grid_id`, `get_data()`), so code that works on GRIB fields works on Zarr ones. Pass `format="grib"` or
`format="zarr"` to skip the detection. See "Reading Zarr" below.

```python
import gribtoarrow

for source in ("forecast.grib2", "era5.zarr"):
    reader = gribtoarrow.open(source)          # GribReader for the first, ZarrReader for the second
    print(type(reader).__name__, next(iter(reader)).variable)
```

### Reading Zarr

`ZarrReader` reads CF style Zarr stores (ARCO-ERA5, WeatherBench 2, Dynamical.org and similar). Each field is one horizontal 2-D slice
at fixed time, level and member. The values are decoded in C++ and handed over as Arrow, with the same columns and ordering as for GRIB.
Reading only: it does not write Zarr.

What it reads:

| | |
|---|---|
| Zarr versions | v2 and v3, including v3 sharding (`sharding_indexed`) |
| Codecs | blosc (lz4, zstd) with shuffle, zstd, zlib / gzip, and uncompressed |
| Where | a local directory, `http://`, `https://`, `gs://` and `s3://` (anonymous, via their public HTTPS endpoints), and any fsspec URL with `storage_options` |
| Metadata | consolidated (`.zmetadata`, v3 `zarr.json`) or found by listing |
| Decoding | CF time (`<unit> since <date>`) and lead times, `scale_factor` / `add_offset`, `_FillValue` as null |
| Grids | regular lat/lon (any order of the dimensions, including `(time, longitude, latitude)`, ascending or descending, -180..180 or 0..360), and curvilinear grids with 2-D `latitude` / `longitude` coordinates |
| Projected stores | HRRR-style stores that only have `x` / `y` need the grid passed as `coords=` (see below) |

Not supported: Zarr `datetime64` / `timedelta64` dtypes and time calendars other than `standard`, `gregorian` and
`proleptic_gregorian`.

The test suite runs against small fixture stores that cover each layout (ARCO-like v2, WeatherBench 2 dimension order, sharded v3,
a -180..180 grid, curvilinear, packed int16, an HRRR-like nested store) and compares the decoded values with xarray. The live tests
(`pytest -m network`) compare against xarray on Google ARCO-ERA5 (v2), a sharded v3 Dynamical.org GFS store and a WeatherBench 2
store. The sharded v3 layout of Dynamical.org's ECMWF stores and NOAA's HRRR Zarr are covered through the fixture stores of the same
layout, not by live tests.

#### Points over time: ARCO-ERA5 2 m temperature

```python
from datetime import datetime
import polars as pl
import gribtoarrow

locations = pl.DataFrame({
    "name": ["London", "Edinburgh", "Cardiff"],
    "lat": [51.51, 55.95, 51.48],
    "lon": [-0.13, -3.19, -3.18],             # any longitude is wrapped (see "Latitude and longitude")
})

reader = gribtoarrow.open("gs://gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3",
                          variables=["2m_temperature"])
table = (reader
         .where(valid_time=slice(datetime(2020, 1, 1), datetime(2020, 1, 8)))   # 168 hourly fields
         .extract_points(locations))
df = pl.from_arrow(table)       # message_id, shortName, ..., name, lat, lon, datetime, distance, nearestlatitude, nearestlongitude, value
```

`extract_points` plans the chunks of all the selected fields together. It first fetches each chunk's blosc header, then only the blosc
blocks that hold the points, and decodes them in parallel. It returns the rows of
`with_locations(locations).where(...).to_table()`, so the output has the same columns as the GRIB location tables. If the points are
close together, most of a chunk is never downloaded (see the comparison below).

#### 3-D variables at levels

```python
reader = gribtoarrow.open("gs://gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3",
                          variables="temperature")
table = (reader
         .where(level=[500, 850], valid_time=slice(datetime(2020, 1, 1), datetime(2020, 1, 1, 6)))
         .extract_points(locations))
```

`level=` takes a value or a list, and `level_type=` is available for stores that have more than one kind of level. Without `level=`,
every level of the variable is read: on ARCO each 3-D hour holds 37 levels and is 85 MB compressed, so select levels first.

#### One day to Parquet

```python
result = (gribtoarrow.open("gs://gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3",
                           variables=["2m_temperature", "10m_u_component_of_wind", "10m_v_component_of_wind"])
          .where(valid_time=slice(datetime(2020, 1, 1), datetime(2020, 1, 2)))
          .to_parquet("era5_day/", max_workers=4))
print(result.rows, result.messages, result.files[:2])
```

The files are written the same way as for GRIB (see "Write Parquet in parallel"): long layout by default, with
`partition_by=`, `single_file=`, compression and the other options of `to_parquet`.

#### `sel` and `where`

Both narrow the reader before any value is decoded, and they can be combined. They differ in what they match:

| | `sel(**dimensions)` | `where(**properties)` |
|---|---|---|
| Names | dimensions of the store, as written there (`time`, `level`, `step`, ...) | properties of the field (`variable`, `level`, `level_type`, `valid_time`, `reference_time`, `step`, `start_step`, `step_type`, `member`, ...) |
| `slice(a, b)` | both ends included, like xarray's `.sel` | `a <= value < b`, either end may be `None`, like `GribReader.where` |
| A list | those values | any of those values |
| Compared with | the decoded coordinate: datetimes (or ISO strings), `timedelta` for lead times, numbers | the same properties `GribReader.where` uses |

```python
reader = gribtoarrow.open("era5.zarr")

# the hourly fields at 00, 01 and 02 UTC: both ends of a `sel` slice are included
reader.sel(time=slice("2020-01-01T00", "2020-01-01T02"))

# the fields at 00 and 01 UTC: the end of a `where` slice is excluded
reader.where(valid_time=slice(datetime(2020, 1, 1, 0), datetime(2020, 1, 1, 2)))
```

`where` conditions on `variable`, `valid_time`, `reference_time`, `step`, `level`, `level_type` and `member` are applied to the
coordinates (a binary search on a sorted coordinate, else a vectorised mask), so a selection of a few fields out of a store with
millions walks only those fields. Other keys are tested per field.

#### Remote stores, credentials and projected grids

```python
# anonymous gs:// and s3:// work as they are; for credentials use fsspec options
reader = gribtoarrow.open("s3://my-bucket/era5.zarr", storage_options={"key": "...", "secret": "..."})

# a store whose arrays are stored below a group, restricted to some variables
reader = gribtoarrow.ZarrReader("https://example.org/model.zarr", group="forecast", variables=["t2m", "u10"])

# projected stores without latitude / longitude arrays (HRRR): pass the grid, in the C order of (y, x); the same replaces a
# latitude coordinate that is not one in degrees north (radians, colatitude, rotated pole), which otherwise raises
reader = gribtoarrow.open("hrrr.zarr", coords={"latitude": lat2d, "longitude": lon2d})
```

#### `partial_threshold` and `cache_bytes`

```python
reader = gribtoarrow.ZarrReader(
    "gs://gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3",
    partial_threshold=0.5,           # the default
    cache_bytes=32 * 2**20,          # the default is 512 MiB
)
```

- **`partial_threshold`** (0 to 1, default 0.5): when reading values at locations, only the blosc blocks (or the inner chunks of a
  sharded array) that hold the points are fetched if they are at most this fraction of the chunk's blocks; otherwise the whole chunk
  is. `0` never reads partially and `1` always does. Points spread over the globe touch every block, so they read the whole chunk in either case.
- **`cache_bytes`**: the size of the cache of decoded chunks, shared by the fields of one reader. A smaller cache lowers memory.
  Reading values at locations with `extract_points` decodes only the blocks that hold the points and does not fill
  this cache, so it matters for whole-field reads. In the benchmark below, 1,000 scattered points over 168 hours peaked at 243 MB
  (it was 917 MB before this change, when every whole chunk was decoded into the cache).

#### Compared with xarray, zarr-python and TensorStore

All of these ran on Google ARCO-ERA5 (`full_37-1h-0p25deg-chunk-1.zarr-v3`, Zarr v2, one hour of the whole globe per chunk) over a
home connection. Wall times are medians of 3 runs of fresh processes, except where marked. xarray is 2026.12.0 with zarr-python 3.4.2
(`open_zarr(chunks=None)`); TensorStore 0.1.87 was given integer indexes, since it has no labels.

| Scenario | gribtoarrow | xarray + zarr-python | TensorStore | Time, xarray / gribtoarrow | Bytes downloaded, xarray / gribtoarrow |
|---|---|---|---|---|---|
| 2 m temperature, 1,000 clustered points (5x5 degree box), 168 h | 13.0 s, 53.5 MB | 57.9 s, 393.5 MB | 52.9 s, 393.3 MB | 4.5x | 7.4x |
| the same, 720 h (1 run for xarray and TensorStore) | 69.2 s, 229.3 MB | 271.5 s, 1,687.9 MB | 274.6 s, 1,687.7 MB | 3.9x | 7.4x |
| temperature, 10 clustered points x 37 levels, 6 h | 13.8 s, 78.7 MB | 70.6 s, 511.5 MB | 70.0 s, 511.3 MB | 5.1x | 6.5x |
| the same, 24 h (1 run for xarray and TensorStore) | 54.5 s, 314.1 MB | 448.1 s, 2,044.9 MB | 394.8 s, 2,044.7 MB | 8.2x | 6.5x |
| 2 m temperature, 1,000 scattered points, 168 h | 48.0 s, 393.5 MB | 46.4 s, 393.5 MB | 44.9 s, 393.3 MB | 0.97x | 1.0x |
| one global field, 2 m temperature | 1.75 s, 2.5 MB | 2.52 s, 2.6 MB | 0.75 s, 2.3 MB | 1.4x | 1.0x |
| 3 variables x 24 h to Parquet (74.8 million rows), `to_parquet` with 4 workers | 31.8 s, 216.4 MB | 38.9 s, 216.4 MB | 37.1 s, 216.2 MB | 1.2x | 1.0x |

Ratios above 1 mean gribtoarrow is faster or downloads less. Rows come from different sessions, so only the ratios within a row are
meaningful. The full tables (with zarrs-python, Dask, peak memory, request counts, local copies and the session of each row) are in the
[Zarr section of RESULTS.md](https://github.com/hugopendlebury/gribtoarrow/blob/main/benchmarks/RESULTS.md#zarr-gribtoarrow-vs-xarray--zarr-python--tensorstore).

- **Where it wins: points that are close together, and 3-D levels.** ARCO stores a whole hour of the globe in one chunk, and a chunk is
  split into blosc blocks. A 5 degree box lies in one block of eight, and 10 points at 37 levels touch about 37 of 294 blocks, so
  gribtoarrow fetches only those. It downloaded 6.5 to 7.4 times fewer bytes and was 3.9 to 8.2 times faster than xarray and TensorStore, whose
  wall time is the time to download whole chunks.
- **Where it ties: scattered points and bulk export.** 1,000 points spread over the globe touch every block, so everything
  is downloaded by every tool and gribtoarrow was 3 % slower than xarray (48.0 s vs 46.4 s, same session), with a lower peak memory (243 MB vs 267 MB). Exporting whole fields is bound by the
  network: `to_parquet` was about 20 % faster than xarray (31.8 s vs 38.9 s), with the same bytes.
- **Where it loses: a single field, and local data.** TensorStore was faster on one global field (0.75 s vs 1.75 s) and on every
  local copy (for example 0.12 s vs 0.36 s for one field). gribtoarrow's advantage is downloading fewer bytes, not decoding
  faster. When nothing can be skipped, TensorStore is at least as fast.
- **The link was slow.** The measured bandwidth was 3.4 to 7.4 MB/s, so wall times are dominated by bytes downloaded and the speedups
  are larger than they would be on a fast connection. On a local copy of the data gribtoarrow was 1.2 to 1.6 times faster than xarray
  and 1.5 to 3 times slower than TensorStore.
- **Same values.** Every result (53 comparisons) was checked against xarray: float32 values bit-identical, same grid cells, and
  identical Parquet content.

### Reading tables (Parquet / Arrow)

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
cropped) has no structure in a table unless it is given one (see "Grid and message metadata" below): without it only
`cells="centre"` works and locations use the tolerance of an unstructured grid. The table of `to_table()` holds null for
points missing under a bitmap (or the replacement you chose with `missing=`: then `nearest="valid"` can not tell them from data,
so leave `missing="null"` for tables you will locate in). The input is read into memory, but only the columns the pipeline needs.

**Grid and message metadata.** `to_parquet` (every layout: long, `single_file`, partitioned, and `grid/` and `values/` of the
normalized layout) records two keys in the Parquet key-value metadata of every file it writes. The columns do not change; the
metadata is only in the footers, and costs a JSON object per file. Which features need which attribute, what survives a query
(DuckDB, polars, databases) and how query results carry them: [docs/table-metadata.md](docs/table-metadata.md).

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

### Export a whole file to Parquet with low memory use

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

### Parallel decoding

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

#### Memory and the number of workers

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
variants are in [benchmarks/RESULTS.md](benchmarks/RESULTS.md#update-memory-allocators-on-linux-1-january-2027).

#### Compared with eccodes-python and xarray in parallel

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
  (see [Write Parquet in parallel](#write-parquet-in-parallel)).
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

### Write Parquet in parallel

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

### Summary of a file

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/docs/images/grib_summary_dark.png">
  <img alt="Terminal output of gribtoarrow summary tests/multi_version_multi_grids.grib: 12 messages, GRIB editions 1 and 2, centre ecmf; parameters 10u and tprate on the surface; reference time 2024-03-15, step 3 h, members 1 and 2; four regular_ll grids G1 to G4 with their sizes and lat/lon ranges; and three warnings in amber: mixed GRIB editions, four different grids, and four messages that repeat the identity of another." src="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/docs/images/grib_summary.png">
</picture>

Before reading values, see what a file holds. `repr` of a reader (what a notebook or the REPL shows) reads the headers only, no
values, and lists the parameters, levels, times and grids, followed by diagnostics about anything that is likely to surprise you:

```python
>>> import gribtoarrow
>>> gribtoarrow.open("tests/multi_version_multi_grids.grib")
GribReader('tests/multi_version_multi_grids.grib'): 12 messages, GRIB 1 (6), 2 (6), centre ecmf
Parameters:
  10u  10 metre U wind component (m s**-1; on surface; 6 msg)
  tprate  Total precipitation rate (kg m**-2 s**-1; on surface; 6 msg)
Levels:
  surface: 0
Times:
  reference time: 2024-03-15
  valid time: 2024-03-15 03:00
  steps h: 3
  members: 1, 2
Grids:
  G1: regular_ll 233 x 169, lat 72..30 (step 0.25), lon -13..45 (step 0.25), 3 msg, 10u
  G2: regular_ll 301 x 181, lat 55..10 (step 0.25), lon -130..-55 (step 0.25), 3 msg, 10u
  G3: regular_ll 233 x 169, lat 72..30 (step 0.25), lon 347..45 (step 0.25), 3 msg, tprate
  G4: regular_ll 301 x 181, lat 55..10 (step 0.25), lon 230..305 (step 0.25), 3 msg, tprate
Diagnostics:
  warning: messages of different GRIB editions (GRIB1: 6, GRIB2: 6); keys and names can differ between them
  warning: 4 different grids (G1: 10u; G2: 10u; G3: tprate; G4: tprate); their rows do not share coordinates
  warning: 4 message(s) repeat the identity of another (e.g. 10u level 0 step 3); the later ones may overwrite or double count
```

A `warning` is likely to make results wrong or surprising (mixed GRIB editions, several grids, duplicate messages, a rate next to
its accumulation, messages without a short name ...); a `note` is information (the same quantity under several names, an
accumulated parameter, uneven steps, several runs ...). The report follows `where`, and lists longer than 12 items are cut to
`a, b, c ... z (N)`; a file of more than 100,000 messages shows a one-line note until you ask for the summary yourself.

- `reader.summary()` (cached; it does not disturb an iteration in progress) or `gribtoarrow.summarize(path_or_reader)` returns a
  `Summary`: `print` it, or use `.parameters`, `.levels`, `.times`, `.grids`, `.diagnostics`, `.to_dict()` and `.to_tables()`
  (Arrow tables). `.format(max_items=30)` prints longer lists.
- The same report is available in a terminal, with `--format json` for scripts and `--fail-on-warning` to exit 5 when there is a
  warning (useful in a pipeline that checks its inputs):

```console
$ gribtoarrow summary tests/multi_version_multi_grids.grib
$ gribtoarrow summary forecast.grib2 --where variable=2t,tp -f json
$ gribtoarrow summary incoming/*.grib2 --fail-on-warning
```

### Command line

The `gribtoarrow` command reads GRIB (or Zarr) and writes tables without any Python code. Every command takes the same
`--where KEY=VALUE[,VALUE...]` filter, and the output format follows the extension of `-o` (`.csv`, `.json`, `.parquet`,
`.arrow`), or can be set with `-f`. Without `-o` the output goes to stdout as CSV, or as an aligned table for `info`.

```console
$ gribtoarrow info tests/ecmwfaifs0h.grib --where variable=2t
$ gribtoarrow convert forecast.grib2 --where variable=2t,tp --where step=0,6 -o values.parquet
$ gribtoarrow points forecast.grib2 --locations stations.csv --nearest valid -o values.csv
$ gribtoarrow points forecast.grib2 --locations stations.csv --neighbours 4 --interpolate idw -f json
```

- `info` lists one row per field (variable, level, step, valid and reference time, member, grid) without decoding values.
- `convert` writes every grid point of every field, one row each.
- `points` writes the values at the locations of a CSV file (columns `lat` and `lon`, other columns are kept). It takes the
  same options as `with_locations`: `--nearest valid`, `--max-distance`, `--neighbours`, `--interpolate idw` or `bilinear`, and `--local-time`.
- `summary` prints what the files hold and what looks odd (see above): `--format json`, `--fail-on-warning`.
- `describe` prints the columns (name and type) of a command's output without the rows, so a script or an agent can read the
  schema first: `gribtoarrow describe convert`, or `gribtoarrow describe points forecast.grib2 --locations stations.csv`.

Three options keep output small and predictable. `--limit N` writes at most N rows (a note on stderr says how many were left
out). `--key paramId --key gridType` adds the values of eccodes keys as columns of `info`. `-f jsonl` writes one JSON record per
line. A `--where` that matches nothing prints a warning, or exits 4 with `--strict`.

Exit status: 0 success, 1 another error (such as an output file that can't be written), 2 bad usage, 3 an input that
is missing or can't be read, 4 nothing matched with `--strict`, 5 `summary --fail-on-warning` found a warning. With `--error-format json` (given before the command) errors go to
stderr as `{"error": {"code": ..., "message": ...}}`.

Every output starts with a `file` column, so several inputs can be told apart. The same tool runs as `python -m gribtoarrow`.
The tests use local files. To download only some messages of a remote file, use `gribtoarrow.open(url, where=...)` from Python,
which selects byte ranges through the index.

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

## Why gribtoarrow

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
  was faster on a single field and on local data (see "Reading Zarr").

Use xarray instead when you want labelled n-dimensional arrays: arithmetic across dimensions, resampling, aligning datasets,
writing Zarr or NetCDF (gribtoarrow only reads Zarr), or a whole archive opened as one lazy dataset (with Kerchunk/VirtualiZarr).

## How it works

The main entry point is `GribReader(path)`. It is iterable and yields one `GribMessage` per message, and a message keeps its
eccodes handle alive for as long as you hold it. Fluent methods configure the reader:

- **`with_locations(table_or_csv)`** returns, for each location, the value at the nearest grid point.
  - The nearest point lookups are cached per grid, identified by `md5GridSection` where eccodes provides it. So messages that
    share a grid only pay for the lookup once, even in a file that mixes grids and GRIB editions.
  - **Regular grids** (`regular_ll` / `regular_gg`): a location must be inside the grid's lat/lon bounding box. The nearest point
    comes from eccodes' own search, run on a simple-packed copy of the message. Without the copy, eccodes would re-decode the field
    for every location.
  - **Other grids** (lambert, polar_stereographic, mercator, reduced_gg, space_view, ...) have no lat/lon box.
    - The nearest point is found with an exact k-d tree over the grid points, built once per grid. eccodes' own search on these
      grids is brute force: about 0.3 s per location on a 1.9 million point Lambert grid.
    - The result is the same point as eccodes gives, with the same indexes, `nearestlatitude` / `nearestlongitude` and `distance`
      in km on the message's earth radius. Equidistant ties go to the lowest index.
    - A location is inside the grid if its nearest point is close enough. For grids with a spacing in metres (`DxInMetres` /
      `DyInMetres`, or `Dx` / `Dy` in GRIB1) that means within 0.75 · √(Dx² + Dy²); for other grids, within 1.5 times the median
      grid spacing.
    - Rotated grids still use eccodes' search.
  - Locations outside a message's grid are dropped. `with_enabled_station_filtering(False)` turns this off, and a location outside
    the grid then raises a `GribException` instead of returning the value of a far away grid point.
  - Longitudes may be given in any convention (-180..180, 0..360, or further around): the lookup wraps them with
    `normalise_lonlat`, so -0.13 and 359.87 pick the same grid point on every grid. A latitude outside [-90, 90] is dropped
    like a location outside the grid (`invalid_lat="raise"` raises `ValueError` naming the column instead, and `"clamp"` looks it
    up at +-90). The `lat` / `lon` you passed are returned unchanged. `nearestlongitude` is the
    longitude of the grid point in [-180, 180) (`longitudes="file"`: as the file stores it, see "Output longitudes").
  - A value equal to the message's `missingValue` is returned as null only when the message has a bitmap (see the `missing` setting for what to return instead).
- **`with_conversions(table_or_csv)`** applies arithmetic to every message with a matching `parameterId`, using `pyarrow.compute`.
- Every reader can be iterated any number of times: each `iter(reader)` (a `for` loop, `list()`, `to_table()` ...) starts a new pass from the first message. A pass is its own iterator, so `it = iter(reader); header = next(it); for m in it: ...` carries on after the first message; a pass abandoned for a later one raises `RuntimeError` if advanced, and `next(reader)` is deprecated (use `next(iter(reader))`). Each pass restarts at the first message; a source which cannot seek (e.g. a pipe) can be read once, a second pass raises `GribException`. `with_repeatable_iterator()` is deprecated and does nothing (it emits a `DeprecationWarning`; `repeatable=False` raises `ValueError`).

Release wheels and `pip install` builds release the GIL while decoding, so threads scale, and the bundled eccodes is built with
its thread support (`ENABLE_ECCODES_THREADS`). Thread safety:
- **Messages of one reader can be used concurrently**: any number of threads may call `get_data()` / `get_data_with_locations()` and the
  getters on different messages of the same reader at the same time, including while another thread iterates. The nearest point
  cache is shared and built once per grid. `GribReader.map` and `to_table` do this for you (see "Parallel decoding").
- **Iterating a reader is sequential**: `next()` advances one file position. Concurrent calls are serialised, not parallel, and
  would split the messages between the threads.
- **Configure first**: call `with_locations`, `with_conversions` and `with_enabled_station_filtering` before
  any thread starts decoding. Changing them meanwhile is not supported.
- A message is not meant to be shared between threads while it is being decoded (though its getters are safe).
- If you build against your own eccodes, it must be configured with `-DENABLE_ECCODES_THREADS=ON` (the default is OFF) for
  concurrent decoding to be safe. `scripts/build_eccodes.sh` does this.

## License

gribtoarrow is released under the [MIT License](LICENSE).

## Building from source

The build uses scikit-build-core, CMake, nanobind and the vendored nanoarrow (`third_party/nanoarrow`). Neither Arrow C++
nor pyarrow is needed to build. You need:
- A C++17 compiler.
- CMake >= 3.26.
- An eccodes install: `brew install eccodes`, `apt-get install libeccodes-dev`, or build one with
  `scripts/build_eccodes.sh <prefix>` and point CMake at it with `CMAKE_PREFIX_PATH=<prefix>` or `ECCODES_ROOT=<prefix>`.
  eccodes >= 2.41 is recommended; older versions have a GRIB1 nearest-point bug on negative longitude grids.
- Static zstd and c-blosc2 for the native Zarr codecs (`GRIBTOARROW_WITH_ZARR`, ON by default): build them with
  `scripts/build_zarr_deps.sh <prefix>` (into the same prefix as eccodes is fine) and add the prefix to `CMAKE_PREFIX_PATH`
  (`:`-separated in the environment variable). zlib comes from the system. Pass `-DGRIBTOARROW_WITH_ZARR=OFF` to skip them.

Then:

    uv sync            # builds the extension into .venv and installs the dev/test dependencies
    uv run pytest      # runs the test suite
    uv build           # builds an sdist and a wheel into dist/ (the wheel is not relocatable on its own)

If eccodes is installed somewhere unusual, pass its prefix, e.g. `CMAKE_PREFIX_PATH=/usr/local uv sync`.

To build with AddressSanitizer and UBSan (the CMake option `GRIBTOARROW_SANITIZE`), run
`uv sync --config-setting=cmake.define.GRIBTOARROW_SANITIZE=ON`.
The CMake option `GRIBTOARROW_TSAN` builds with ThreadSanitizer instead (the two cannot be combined). Run Python with the
sanitizer runtime preloaded (`DYLD_INSERT_LIBRARIES` on macOS, `LD_PRELOAD` on Linux) to use either build.

The code is in two parts:
- **The compiled core, `gribtoarrow._core`** (`src/`): everything that needs eccodes. It builds the Arrow data with nanoarrow and
  exposes it through the PyCapsule protocol.
- **The Python layer** (`gribtoarrow/_reader.py`): the public `GribReader` / `GribMessage`. It uses pyarrow's Python API to read
  CSVs, cast types, apply conversions and assemble the tables.

### Release wheels

Relocatable wheels are built with [cibuildwheel](https://cibuildwheel.pypa.io). The configuration is in `pyproject.toml` and
the GitHub Actions workflow is `.github/workflows/wheels.yml`. `scripts/build_eccodes.sh` builds eccodes and libaec, which
auditwheel (Linux), delocate (macOS) or delvewheel (Windows) vendor into the wheel; `scripts/build_zarr_deps.sh` builds static zstd and c-blosc2, which are linked into the extension. Pushing a `v*` tag publishes to PyPI with trusted publishing.

    uvx cibuildwheel --platform linux      # needs docker
    uvx cibuildwheel --platform macos
    uvx cibuildwheel --platform windows    # run from an x64 Native Tools prompt, with Git Bash and python on PATH

## What changed in 0.4 (unreleased)

- **Lazy queries:** `scan_grib` (a polars `LazyFrame`) and `grib_dataset` (for DuckDB) decode only the messages a query needs. See
  "Query a file lazily".
- **Faster `to_parquet`:** 1.5 to 1.9x faster with one worker, and `single_file=True` is now written in parallel: 4 to 9x faster at 8
  workers (HRRR, 324 M rows, from 35.6 to 4.0 s). The tables read from the files are the same.
- **Faster `to_parquet` for messages that share a grid:** the coordinates, or the locations and their nearest points, are encoded once
  per grid. 100,000 locations are written 1.1 to 2.1x faster at 8 workers and 1.5 to 3.9x faster with one, with less memory, and a
  full decode 1.4 to 1.7x faster with one worker.
- **Faster first lookup of locations on regular grids:** about 2.8x (GFS with 100,000 locations: 0.9 to 0.3 s), for every way of
  reading locations.
- **Locations and shapes without decoding the whole field:** complex packing (GFS, HRRR) is read as a stream of which only the values asked
  for are kept. 100,000 locations take up to 26 % less memory on 8 threads (GFS 497 to 368 MB), and 1,000 locations are read 2.4 to 4.1x faster from HRRR and GFS.
- **Faster simple packing:** `grid_simple` messages are decoded without eccodes, with the same bits: up to about 2x faster with a
  bitmap, 1.1 to 1.7x without, and no change for whole fields with complex or CCSDS packing (GFS, HRRR, ECMWF open data). See "Decoding without eccodes".
- **Zarr reader:** `ZarrReader` reads Zarr v2 and v3 (including sharding) with blosc, zstd and zlib / gzip codecs, from local paths,
  HTTP(S), `gs://`, `s3://` and fsspec. `extract_points` fetches only the blosc blocks that hold the requested points. See
  "Reading Zarr".
- **`gribtoarrow.open()`:** one entry point for GRIB files, GRIB bytes, GRIB URLs and Zarr stores. Every reader yields `Field`
  objects and shares `where`, `map`, `to_table` and `to_parquet` (the `Field` and `FieldReader` protocols).
- **`where` pushdown:** conditions on `variable`, `valid_time`, `reference_time`, `step`, `level`, `level_type` and `member` are
  applied before decoding: to the coordinates of a Zarr store, and to the message metadata for GRIB (`GribReader.where`, new). `sel`
  selects Zarr dimensions by coordinate value.
- **Variable names:** `variable_names="canonical"`, `"noaa"`, `"eccodes"` or a mapping of your own adds a `variable` and a `units` column to `to_table` / `to_parquet`, so the same variable has one name whatever the source; `shortName` and the values are unchanged, and it is off by default. See "Variable names".
- **Time windows:** fields have `start_step` and `step_type` (`instant`, `accum`, `avg`, `max`, `min`: ecCodes `startStep` / `stepType`, or CF `cell_methods` / cfgrib's `GRIB_stepType` on Zarr), and `GribMessage.get_step_range()` gives the `stepRange` (`0-6`). `to_table` / `to_parquet` have a new `startStep` column after `step`, so a `0-6` and a `5-6` accumulation with the same end step can be told apart, and `where(step_type="accum")` / `where(start_step=...)` select on them before decoding. `step` is the end of the window.
- **De-accumulation:** `reader.with_derived(gta.deaccumulated("tp"))` yields the amount in each window next to the messages, whether the file has run totals (ECMWF), 6 hour buckets (GFS, finding the previous step's file in the same directory) or both (HRRR). It streams, decoding each derived field's inputs by byte offset only when asked, and never differences across a missing step (`on_gap=`). `averaged` and `combined_extremes` do the same for means and max / min. `deaccumulate`, `time_mean` and `time_extremes` collect the derived fields into a table. `time_mean(source, "2t", interval=24, method="time" | "midrange" | "both")` gives daily mean temperature as the time mean of the instantaneous fields (`avg_2t`), as `(max + min) / 2` of the max / min fields (`midrange_2t`), or both. See "Accumulations, time means and extremes". `degree_days` / `time_degree_days` turn the daily mean temperature into heating or cooling degree days (`hdd_2t`, `cdd_2t`) for any base in degC, degF or K.
- **Derived thermodynamic variables:** `relative_humidity` / `dewpoint` (and their `*_fields` streaming forms) pair temperature with dewpoint, relative humidity or specific humidity (with the level's pressure or a pressure field), using the IFS's saturation vapour pressure over water, ice or the mixed phase. `wind_chill` (JAG/TI index of the NWS and Environment Canada, from 2t and 10u / 10v or a wind speed; null above 10 degC or at 4.8 km/h and less) and `heat_index` (NWS algorithm, from 2t with 2r or 2d) follow the same pattern, as do `apparent_temperature` (Steadman as the BoM, or the NWS: wind chill, heat index, else the temperature), `potential_temperature` and `equivalent_potential_temperature` (Bolton 1980), with the array functions `mixing_ratio_from_specific_humidity` and `specific_humidity_from_mixing_ratio`. See "Humidity, temperature indices and potential temperature".
- **`NearestIndex`:** the exact k-d tree for nearest grid points is now grid-agnostic (curvilinear and unstructured grids too) and exported for direct use. `NearestIndex.query_k` gives the k nearest grid points of each query.
- **Station helpers:** `with_locations` (and `ZarrReader.extract_points`) take `nearest="valid"` (the nearest grid point that has a value, within `max_distance`), `neighbours=k` (with a `rank` column) and `interpolate="idw"`. See "Station helpers". These helpers are inspired by polarsgeotools (https://github.com/hugopendlebury/polarsgeotools).
- **Bilinear interpolation:** `with_locations(interpolate="bilinear")` (also `ZarrReader.extract_points`, `TableReader` and `points --interpolate bilinear`) interpolates between the corners of the grid cell, on regular and reduced lat / lon and Gaussian grids. `with_h3(method="bilinear")` now uses it; the inverse distance weighting it gave before is `method="idw"`, which also works on projected grids. See "Station helpers".
- **Coordinate normalisation:** new `gribtoarrow.normalise_lonlat(lat, lon, lon_range=..., invalid_lat=...)` wraps longitudes into [-180, 180) or [0, 360) and handles a latitude outside [-90, 90] (raise, clamp or null). `with_locations` uses it for the lookups; a new `invalid_lat="drop" | "raise" | "clamp"` option says what happens to a location whose latitude is outside [-90, 90] (default `"drop"`, as before). A location on the antimeridian is now found whether it, or the grid's edge, is written 180 or -180. See "Latitude and longitude".
- **Missing points in whole grids are null (breaking):** `get_data()` (so `to_table`, `to_parquet`, `__arrow_c_stream__` and the derived fields) now gives null for points missing under a GRIB bitmap, as `get_data_with_locations()` already did, instead of the message's `missingValue` (e.g. 9999). Without a bitmap a value equal to `missingValue` is data and stays. The key is read per message. `to_numpy_grid`, `to_xarray` and `to_geotiff` still give NaN / nodata there. Code which compared `Values` with 9999 should use `is_null()` / `null_count`. The new `missing` setting chooses the replacement: `missing="file"` gives the file's `missingValue` as before, `missing=-999.0` your own value (`get_defaults()`, `set_defaults`, `settings`, `GRIBTOARROW_MISSING`; see "Missing points").
- **Output longitudes:** every longitude of a grid point in the output (`Longitudes`, `nearestlongitude`, the `longitude` of shapes) is now in [-180, 180) by default, whatever the file uses (GRIB2 grids came back 0..360). `longitudes="file"` (per call, or `set_longitudes` / the `longitudes` context manager for the process) gives the earlier output, and `"both"` adds the file's value as `FileLongitudes` / `nearestfilelongitude` / `file_longitude`. Lookups are unchanged. A Zarr latitude coordinate in radians, a colatitude, a rotated pole `grid_latitude` or with values beyond +-90 now raises `ValueError` (`coords=` replaces it). See "Output longitudes".
- **Local time:** `with_locations(local_time=True)` appends `timezone` and `local_datetime` columns. New module `gribtoarrow.timezones` (`lookup`, `to_local`); `lookup` needs the optional extra `gribtoarrow[timezones]` (tzfpy).
- **Geometry:** `geometry="point"` or `"wkb"` on `to_table`, `to_parquet`, `extract_points` and `extract_shapes` adds a GeoArrow `geometry` column, and `to_parquet` writes GeoParquet. New module `gribtoarrow.geometry` (`add_geometry`, `points`, `geometry_field`). See "Geometry for maps and GIS".
- **Conservative H3 remapping:** `to_table` / `to_parquet(h3_resolution=..., h3_method="conservative")` and `convert --h3-method conservative` give one row per hexagon with the area-weighted mean of the grid cells overlapping it and a `coverage` column, so area-weighted totals are conserved (precipitation, fluxes). `gribtoarrow.h3` gets `conservative_weights`, `remap_conservative`, `cell_area_km2` and `pentagons`. See "H3 hexagons".
- **H3 hexagons:** `to_table` / `to_parquet(h3_resolution=...)` (an integer or `"auto"`) and `convert --h3-resolution` add a `uint64` `h3` column; `with_h3(cells_or_shapes)` reads the values at the centres of hexagons. New module `gribtoarrow.h3` (`cells`, `add_h3`, `suggest_h3_resolution`, `cells_in_shapes`, `to_string`), built on the H3 C library (v4.6, vendored). See "H3 hexagons".
- **Shapes:** `with_shapes` selects the grid points inside GeoJSON, shapefile, WKT / WKB or `__geo_interface__` polygons, for GRIB and Zarr, with labels, properties, `if_empty` and `cells=` ("centre", "touched" or "fraction"). `ZarrReader.extract_shapes` is the batched form. Shapefiles need the optional extra `gribtoarrow[shapes]` (pyshp). See "Selecting regions with shapes".

## What changed in 0.3

0.3 is a rewrite of the internals; existing code keeps working unchanged.

- **Pythonic API and type hints:** every public method of `GribReader` and `GribMessage` now has a snake_case name
  (`get_data`, `with_locations`, `try_get_key`, ...) with full type hints and docstrings, and the package ships `py.typed`.
  The old camelCase names (`getData`, `withLocations`, ...) are kept as aliases, including their old keyword argument
  names (`getNumericParameterOrDefault(parameterName=..., defaultValue=...)`), so existing code runs unchanged.
- **Build and packaging:**
  - Poetry, `setup.py` and `build.py` are replaced by uv + scikit-build-core.
  - pybind11 is replaced by nanobind with the stable ABI.
  - Arrow C++ is replaced by nanoarrow and the PyCapsule protocol.
  - The result is wheels for Linux and macOS on both CPU architectures, one wheel for every Python >= 3.12, and support for any
    pyarrow >= 14. Before, a wheel only worked with one CPU, one Python version, one libc and one pyarrow build.
- **Memory and lifetime:** all manual `malloc` / `new` are now RAII. This fixes leaks in `get_data()`, `get_data_with_locations()`,
  the string getters and the reader's file handle. Messages stay valid after iteration, and `break` mid-loop is safe.
- **Correctness:**
  - eccodes errors raise Python exceptions instead of exiting the process.
  - Dates are timezone independent.
  - Longitude handling and multi-chunk location tables are fixed.
  - The 65,535 location limit is removed.
  - The first matching conversion now wins.
  - Missing values come from eccodes' bitmap instead of a hard-coded 9999.
- **Locations:**
  - Every grid type is supported, with a fast exact nearest search on non-regular grids.
  - Results are cached per grid, so files mixing grids and GRIB editions are handled correctly.
  - Nearest-point extraction is up to 95x faster on large location sets.
  - 0..360 longitudes are accepted.
  - `try_get_key` returns the key's native type.
- **Parallel decoding:** `GribReader.map(func, max_workers=...)` and `GribReader.to_table(max_workers=...)` decode messages in a thread
  pool (up to 5x faster on 8 cores), and messages of one reader can now be used from several threads. The reader's old "one reader per
  thread" rule is gone. The bundled eccodes is built with `ENABLE_ECCODES_THREADS`, and the coordinates of a grid are computed once
  and shared by all messages with that grid, which also speeds up `get_data()` in a plain loop.
- **Parquet export:** `GribReader.to_parquet` decodes and writes in parallel (a Parquet file per worker thread, optional hive
  partitions, an optional normalized layout, atomic output), see "Write Parquet in parallel".
- **Memory and remote reads:** `GribReader.from_bytes` reads GRIB from memory, and `GribReader.from_url` / `from_ranges` download only
  the messages you select through a wgrib2 `.idx` or ECMWF `.index` file (`gribtoarrow.read_index`).
- **CI:** GitHub Actions runs the tests on Linux, macOS and Windows, builds every wheel and publishes on tags.

## Documentation

The public classes and methods have docstrings (`help(GribReader)`), and the `tests/` and `pythonApi/` folders contain more
examples.
