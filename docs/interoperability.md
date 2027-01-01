# gribtoarrow: What the Arrow Output Makes Possible

As of 8 December 2026.

## Summary

gribtoarrow turns GRIB1/GRIB2 files and CF-style Zarr stores into Apache Arrow tables: one row per grid point, station or (shape, grid point). Arrow is the common memory format of the modern data stack, so that one step connects weather data to dataframes, SQL engines, Parquet lakes, BI dashboards, web maps and GPU tools, with no format converter in between.

The practical shift is that weather data stops needing xarray, cfgrib or wgrib2 to be useful. A forecaster, analyst or engineer can work with it in the tools they already use, and in the same pipelines as their business data.

- **Zero copy hand-off.** `GribMessage` implements the Arrow PyCapsule protocol (`__arrow_c_stream__`), so `pl.DataFrame(message)`, `pa.table(message)` and `duckdb.sql("... from message")` work directly.
- **Tidy, long format.** Every table has `latitude`/`longitude` (or `Latitudes`/`Longitudes`) and a value column, plus metadata columns such as `datetime`, `parameterId` and `shortName`. That is the shape charting, mapping and SQL tools expect.
- **One API for GRIB and Zarr.** `gribtoarrow.open()` returns the same `Field` interface for a local GRIB file, a GRIB URL read through its `.idx`, or a Zarr store on GCS or S3.

```mermaid
flowchart LR
    S["Sources<br/>GRIB files<br/>GRIB URLs via .idx<br/>Zarr on GCS, S3"] --> G["gribtoarrow<br/>decode, filter<br/>stations, shapes<br/>parallel, remote"]
    G --> A["Arrow tables<br/>zero copy hand-off<br/>one row per point<br/>or Parquet on disk"]
    A --> D["Dataframes and SQL<br/>Polars, DuckDB, pandas"]
    A --> C["Charts and dashboards<br/>Plotly, Altair, Grafana"]
    A --> M["Maps and GIS<br/>GeoPandas, lonboard, QGIS"]
    A --> L["Lakes and services<br/>Parquet, Flight, Arrow JS"]
```

The weather-specific work happens once, in gribtoarrow. Everything to the right is off-the-shelf tooling reading the same Arrow data.

## What the library does on its own

The library covers the weather-specific work: decoding, picking points and regions, filtering and remote subsetting. That work is hard to do in general-purpose tools. Everything after that is left to the Arrow ecosystem.

| Capability | API | What you get |
| --- | --- | --- |
| Decode whole fields | `get_data()`, `to_table()`, `map()` | `Latitudes`, `Longitudes`, `Values` per message (`latitude`, `longitude`, `value` with `names="v1"`), plus metadata columns; parallel on threads without a global lock |
| Values at stations | `with_locations(...)`, `ZarrReader.extract_points` | Nearest grid point (longitudes in any convention, wrapped by `normalise_lonlat`), `nearest="valid"` (skips masked cells), `neighbours=k`, `interpolate="idw"` / `"bilinear"`, `max_distance`, distance in km |
| Local time | `with_locations(local_time=True)`, `gribtoarrow.timezones` | `timezone` (IANA name) and `local_datetime` columns |
| Regions and polygons | `with_shapes(...)`, `extract_shapes` | Grid points inside GeoJSON, shapefile, WKT/WKB or GeoPandas polygons; `cells=` centre, touched or fraction (exact area share) |
| Filter before decoding | `where(...)`, `sel(...)` | Selects by variable, level, valid time, step and member, so unwanted messages are never decoded |
| Remote subsetting | `from_url`, `from_ranges`, `read_index` | Downloads only the selected messages of GFS, HRRR or ECMWF open data, using their `.idx`/`.index` files |
| Zarr | `ZarrReader`, `gribtoarrow.open()` | ARCO-ERA5, WeatherBench 2, Dynamical.org; v2 and v3 with sharding; fetches only the blosc blocks that hold the points |
| Unit conversion | `with_conversions(...)` | Per-`parameterId` arithmetic (K to °C, m to mm) |
| Parquet export | `to_parquet(...)` | Parallel writes, hive partitions, a normalized layout (HRRR: 5.0 GB down to 233 MB), atomic output |
| Nearest-point index | `NearestIndex.query_k` | An exact spherical k-d tree for any point set |

The benchmarks in the repo report 1.6 to 87 times faster than xarray + cfgrib on location extraction, using 3 to 16 times less memory. Decoded values are bit-identical to eccodes.

## Dataframes, SQL and analytics engines

Any tool that accepts Arrow can take gribtoarrow output directly, usually without copying. The output can also go through Parquet, which every engine below reads.

| Tool | How it connects | What it makes possible |
| --- | --- | --- |
| Polars | `gribtoarrow.scan_grib(path)` (a `LazyFrame`: filters decide which messages are decoded), `pl.DataFrame(message)`, `pl.from_arrow(table)`, `pl.scan_parquet` | Fast group-bys (regional means, daily max/min), joins of forecasts to sales or energy data, lazy queries over a whole Parquet archive |
| DuckDB | `gribtoarrow.grib_dataset(path)` (a `WHERE` decides which messages are decoded), `duckdb.sql("select ... from table")` on Arrow variables, `read_parquet('dir/**/*.parquet')` | SQL over forecasts; the spatial extension (`ST_Point`, `ST_Within`, joins to shapes); window functions for accumulations and anomalies |
| pandas | `table.to_pandas()`, or `ArrowDtype` for no copy | Access to the whole pandas stack: statsmodels, scikit-learn, seaborn |
| PyArrow compute and Acero | `pyarrow.compute`, `Table.group_by`, `Dataset` | Filtering and aggregation with no extra dependency |
| DataFusion, chDB, Ibis | Arrow tables or Parquet | SQL or dataframe APIs that run on several backends |
| Spark, Databricks, Snowflake, BigQuery, ClickHouse | Load the Parquet output | Weather features at warehouse scale, joined to enterprise tables |
| scikit-learn, XGBoost, LightGBM, PyTorch | `to_numpy()`, `to_pandas()`, Arrow-backed datasets | Forecast-driven ML: demand, renewables yield, crop models, bias correction of NWP against observations |
| cuDF and RAPIDS (GPU) | `cudf.DataFrame.from_arrow` | GPU group-bys and joins on large ensembles |
| R (arrow, duckdb), Julia (Arrow.jl) | Parquet or Arrow IPC files | The same data in non-Python teams |

In practice, the work that used to need xarray reshaping (station time series, regional averages, ensemble statistics) becomes a single `group_by` or SQL query. Weather can also be joined on time and location to any other table in the organisation.

## Charting and visualisation

The long format (time, location, value) is exactly what declarative charting libraries expect. Meteograms, ensemble plumes and regional time series need no reshaping. Whole-field images are also possible because every row carries its own coordinates.

| Chart | Built from | Good tools |
| --- | --- | --- |
| Meteogram (temperature, wind, precipitation over time at a station) | `with_locations` over every step | Plotly, Altair, matplotlib, hvPlot |
| Ensemble plume and spread (median and percentile band) | `with_locations`, then a `group_by(datetime)` of quantiles over `member` | Plotly, Altair, Bokeh |
| Regional time series (country or catchment mean) | `with_shapes(cells="fraction")` and the area-weighted mean recipe | Any line-chart library, Grafana, Superset |
| Heatmap of a field (lat × lon coloured by value) | `get_data()` on a regular grid | Plotly `density_heatmap`, matplotlib `pcolormesh` after a pivot, Datashader |
| Millions of points rendered at full resolution | `get_data()` on HRRR or GFS (1 to 2 million rows a field) | Datashader + HoloViews, lonboard (GPU) |
| Model comparison (GFS vs ECMWF vs ERA5 at the same stations) | `with_locations` on each source, then a join on name and `datetime` | Any of the above; scatter and error plots |
| Interactive exploration and pivoting | Arrow tables or Parquet | Perspective (Arrow native), Jupyter with Polars, Marimo |
| Dashboards | Parquet or DuckDB files | Grafana (DuckDB or ClickHouse source), Superset, Streamlit, Evidence, Observable Framework |

Polars 1.x includes `df.plot` (Altair) and hvPlot supports Polars, so many of these charts take one line after the extraction.

## Maps and geospatial overlays

Every row carries WGS84 latitude and longitude, so turning the output into map geometry is one step. The data can then be overlaid on basemaps, boundaries, assets or customer locations in desktop GIS, web maps and spatial databases.

| Target | How the output gets there | What it makes possible |
| --- | --- | --- |
| GeoPandas / Shapely | `gpd.GeoDataFrame(df, geometry=gpd.points_from_xy(lon, lat), crs=4326)` | Spatial joins to your own assets; `.explore()` for an instant Leaflet map; reprojection |
| GeoArrow / GeoParquet | Add a point geometry column with `geoarrow-pyarrow`, or write GeoParquet through GeoPandas | A standard file that QGIS, DuckDB, BigQuery, Snowflake and Kepler read as geometry |
| lonboard (deck.gl in Jupyter) | `ScatterplotLayer.from_geopandas(...)`, or GeoArrow directly | Millions of grid points on the GPU, coloured by value, over a basemap |
| kepler.gl, deck.gl (JS), Foursquare Studio | CSV, GeoJSON or Arrow/Parquet | Time-animated forecast maps using the `datetime` column as the time filter; hexbin and heatmap layers |
| Folium / Leaflet, ipyleaflet | GeoJSON or heatmap plugin from the DataFrame | Station markers with forecast popups; shape choropleths from `with_shapes` means |
| Plotly maps (`scatter_map`, `choropleth_map`, `density_map`) | Polars or pandas DataFrame | Interactive maps in dashboards and notebooks; region choropleths keyed on the shape label |
| Cartopy + matplotlib | `get_data()` columns, or pivot to 2-D for `pcolormesh`/`contourf` | Publication-quality maps with coastlines and projections |
| QGIS, ArcGIS | GeoParquet, CSV with lat/lon, or a PostGIS table | Desktop overlay on any layer: roads, grids, farms, flood zones |
| PostGIS, DuckDB spatial, BigQuery GIS | Load Parquet and build `ST_Point(lon, lat)` | Spatial SQL: "max wind gust within 10 km of each substation", joins to polygons, buffers |
| H3 indexing | `to_table(h3_resolution=4)`, `to_parquet(h3_resolution=...)`, `convert --h3-resolution`, or `with_h3(cells)` for the values at hexagon centres; the `h3` column is a `uint64` (`gribtoarrow.h3.to_string` for the text form) | Aggregate different model grids to one hexagon grid with `GROUP BY h3` in DuckDB, Databricks, Snowflake, BigQuery or Trino, so models and observations compare cell for cell. Datasets of different resolutions join after `h3_cell_to_parent` to the coarser one |
| S2 indexing | The `s2` / `polars-s2` extensions on lat/lon | The same idea with S2 cells |
| Raster tools (rasterio, GDAL) | Pivot a regular-grid field to 2-D, write a GeoTIFF or COG | Map tiles (TiTiler), and overlays in GIS that expect rasters |

The `with_shapes` output fits the common choropleth workflow: label, area-weighted mean, then join back to the same GeoJSON for drawing. The polygons that select the data also draw the map. Projected grids (HRRR Lambert) are already given as lat/lon per point, so no reprojection is needed to overlay them.

The grid itself can be drawn the same way: `to_table(geometry="polygon")` (or `"polygon_wkb"`) returns the cell of every grid point as a GeoArrow polygon, the bounds `cells="touched"` uses, for lonboard, GeoPandas and QGIS choropleths, and `to_parquet(geometry="polygon_wkb")` writes them as GeoParquet for DuckDB spatial (`ST_Area`, `ST_Intersects`) and PostGIS. On projected grids the cells are the true, skewed quadrilaterals in longitude / latitude.

H3 is the compact way to put different grids on one footing: see the README section "H3 hexagons" for choosing the resolution (hexagons about twice the grid cell to bin points, no larger than it to sample), mixing resolutions, and the DuckDB and Databricks SQL.

## Storage, serving and pipelines

Parquet output plus remote subsetting turns a weather feed into an ordinary data-engineering pipeline. You fetch only the messages you need, write partitioned Parquet, and every downstream tool reads it.

- **Data lakes.** `to_parquet(partition_by=["shortName", "typeOfLevel"])` writes hive-partitioned files to local disk. They can then go to S3, GCS or Azure, and be registered as Iceberg or Delta Lake tables. Engines prune by variable and only read what a query touches.
- **Scheduled ingestion.** Airflow, Dagster or Prefect can run `from_url(url, where=...)` against each new GFS or HRRR cycle. No full-file downloads, wgrib2 or temporary files are needed.
- **Serving over the network.** Arrow Flight (`pyarrow.flight`) can stream tables to clients at memory speed. FastAPI can return Arrow IPC or Parquet bytes, so a station-forecast API takes a few dozen lines.
- **Browser and JavaScript.** Arrow IPC and Parquet load directly into Apache Arrow JS, DuckDB-WASM, Observable, Perspective and deck.gl. A static site can query a forecast with no backend.
- **Streaming.** Arrow record batches fit Kafka or Redpanda payloads and Arroyo/Flink-style processors, so forecast updates can stream to consumers.
- **Other languages.** Rust (arrow-rs, Polars, DataFusion), Go, Java and C++ read the same IPC or Parquet bytes. The C data interface also lets C/C++ code take the stream in-process.

## Recipes

Each recipe is a few lines from GRIB or Zarr to a chart, map or table. They use the public API as documented in the README. The third-party calls are standard usage of those libraries and have not been run against this repo.

**Meteogram for three cities from the latest GFS run (Plotly)**

```python
import polars as pl, plotly.express as px, gribtoarrow

cities = pl.DataFrame({"name": ["London", "Paris", "Berlin"],
                       "lat": [51.51, 48.86, 52.52], "lon": [-0.13, 2.35, 13.40]})
url = "https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.20261201/00/atmos/gfs.t00z.pgrb2.0p25.f024"
reader = gribtoarrow.GribReader.from_url(url, where=r":TMP:2 m above ground:").with_locations(cities, local_time=True)
df = pl.from_arrow(reader.to_table())
px.line(df, x="local_datetime", y="value", color="name").show()
```

Loop the URL over the forecast hours `f000` to `f120` to get the full meteogram.

**Forecast field on an interactive GPU map (lonboard)**

```python
import geopandas as gpd, polars as pl, gribtoarrow
from lonboard import viz

field = next(iter(gribtoarrow.open("gfs.t00z.pgrb2.0p25.f000").where(variable="2t")))
df = pl.from_arrow(field.get_data()).to_pandas()
gdf = gpd.GeoDataFrame(df, geometry=gpd.points_from_xy(df.Longitudes, df.Latitudes), crs=4326)
viz(gdf)   # about 1 million points, rendered on the GPU
```

**Country choropleth of mean 2 m temperature (Plotly or Folium)**

```python
import polars as pl, json, plotly.express as px
from gribtoarrow import GribReader

points = GribReader("era5.grib").with_shapes("countries.geojson", label="name", cells="fraction").to_table()
w = pl.col("fraction") * pl.col("latitude").radians().cos()
means = (pl.from_arrow(points).filter(pl.col("value").is_not_null())
         .group_by("shape").agg(((pl.col("value") * w).sum() / w.sum()).alias("mean")))
geo = json.load(open("countries.geojson"))
px.choropleth_map(means, geojson=geo, locations="shape", featureidkey="properties.name", color="mean").show()
```

**Spatial SQL against your own assets (DuckDB)**

```python
import duckdb, gribtoarrow

gribtoarrow.open("hrrr.t00z.wrfsfcf00.grib2").where(variable="gust").to_parquet("gust/")
duckdb.sql("INSTALL spatial; LOAD spatial;")
duckdb.sql("""
  select s.site_id, max(g.Values) as max_gust
  from 'substations.parquet' s
  join read_parquet('gust/*.parquet') g
    on ST_DWithin_Spheroid(ST_Point(g.Latitudes, g.Longitudes), ST_Point(s.lat, s.lon), 10000)
  group by s.site_id order by max_gust desc
""").show()
```

For large grids, use `with_locations(neighbours=k)` instead of a spatial join. It is much faster, because the k-d tree already does the work.

**Hourly rain from run totals and buckets in SQL (DuckDB)**

`tp` in GRIB is an accumulation over a window `startStep`–`step`: ECMWF from the start of the run (`0-1`, `0-2` ...),
GFS in 6-hour buckets (`0-3`, `0-6`, `6-9`, `6-12`). Putting `startStep` in the partition makes one `lag()` handle
both: a field minus the previous field of its own bucket, and the first field of a bucket is already an amount.
`datetime - step` is the run.

```python
import duckdb, gribtoarrow

for step in (3, 6, 9, 12):
    gribtoarrow.open(f"gfs.t00z.pgrb2.0p25.f{step:03d}").where(variable="tp").to_parquet(f"tp/f{step:03d}")
duckdb.sql("""
  select shortName, level, datetime,
         coalesce(lag(step) over w, startStep) as startStep, step,
         Latitudes, Longitudes,
         greatest(Values - coalesce(lag(Values) over w, 0), 0) as Values   -- clip packing noise below 0
  from read_parquet('tp/**/*.parquet')
  where shortName = 'tp'
  window w as (partition by shortName, level, typeOfLevel, datetime - to_hours(step), startStep,
                            Latitudes, Longitudes
               order by step)
""").show()
```

This equals `gribtoarrow.deaccumulate("tp/", "tp")` (a test checks it on ECMWF and GFS fixtures), which reads the same
dataset one field at a time instead of sorting every point. The SQL doesn't cover HRRR, which has both `0-N` and
`N-1..N` in a file (keep one family with `where startStep = 0`), a missing step (the difference silently spans
the gap; `deaccumulate` raises), means (weight by window length) or `interval=` / `rate=`.

**ERA5 climatology to a dashboard (Zarr, Parquet, Grafana or Superset)**

```python
from datetime import datetime
import gribtoarrow

(gribtoarrow.open("gs://gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3",
                  variables=["2m_temperature"])
   .where(valid_time=slice(datetime(2020, 1, 1), datetime(2021, 1, 1)))
   .extract_points("stations.csv"))   # then write to Parquet and point DuckDB, ClickHouse or Superset at it
```

## Gaps and next steps

The interoperability story is strong for tables and points. Raster and geometry workflows still need a step of glue from the user.

| Gap | Effect today | Possible addition | Issue |
| --- | --- | --- | --- |
| No geometry column in the output | Users build points themselves before GeoPandas, lonboard or QGIS can use them | Emit a GeoArrow `point` column (`geometry="geoarrow"`), and write GeoParquet metadata in `to_parquet` | [#12](https://github.com/hugopendlebury/gribtoarrow/issues/12) |
| No 2-D raster output | Contours, `pcolormesh`, GeoTIFF and map tiles need a manual pivot | A `to_numpy_grid()` or `to_xarray()` for regular grids, and a COG writer | [#13](https://github.com/hugopendlebury/gribtoarrow/issues/13) |
| Column names differ by path | Resolved, opt-in: `names="v1"` (per call) or `gribtoarrow.set_column_names("v1")` gives `latitude`, `longitude`, `value` on every path (the grid point). The legacy names stay the default and will change in a future release | Switch the default to `"v1"` | [#14](https://github.com/hugopendlebury/gribtoarrow/issues/14) |
| Wind as u/v components | Resolved: `gribtoarrow.wind` pairs u/v fields, adds `wind_speed` and `wind_direction`, and rotates grid-relative winds to east / north on Lambert, polar stereographic and rotated lat/lon grids (#22) | Grid-relative winds from Zarr or from tables are not rotated automatically (use `rotate_wind`); other projections raise | [#16](https://github.com/hugopendlebury/gribtoarrow/issues/16), [#22](https://github.com/hugopendlebury/gribtoarrow/issues/22) |
| Read only | No GRIB, Zarr or NetCDF output | Out of scope by design; use xarray for writing | |

The first two would remove most of the glue in the maps and charts sections. They would make the library work directly with lonboard, kepler.gl, QGIS and tile servers.
