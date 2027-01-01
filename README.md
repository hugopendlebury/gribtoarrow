# gribtoarrow

gribtoarrow reads weather data in GRIB (GRIB1 and GRIB2) and Zarr and gives it to you as [Apache Arrow](https://arrow.apache.org)
tables, ready for polars, pandas, DuckDB or Parquet.

**[Documentation](https://gribtoarrow.readthedocs.io/en/latest/)** ·
[Getting started](https://gribtoarrow.readthedocs.io/en/latest/getting-started/) ·
[API reference](https://gribtoarrow.readthedocs.io/en/latest/reference/api/readers/) ·
[Changelog](https://gribtoarrow.readthedocs.io/en/latest/about/changelog/)

## Installing

    pip install gribtoarrow      # or: uv add gribtoarrow

The wheels for Linux, macOS and Windows (Python 3.10 and later) bundle ecCodes, so it does not need to be installed.

This page describes version 0.4. Until 0.4 is on PyPI, `pip` installs 0.1.13, which lacks most of what is shown here:
[build from source](https://gribtoarrow.readthedocs.io/en/latest/about/building/) instead.

## Examples

Read every message of a file:

```python
from gribtoarrow import GribReader

for message in GribReader("forecast.grib2"):
    print(message.get_short_name(), message.get_step(), message.get_data().num_rows)
```

Query a file with polars or DuckDB. Only the messages that the filter needs are decoded
([lazy queries](https://gribtoarrow.readthedocs.io/en/latest/guide/lazy/)):

```python
import duckdb
import polars as pl
import gribtoarrow as gta

frame = gta.scan_grib("forecast.grib2")
frame.filter(pl.col("shortName") == "2t", pl.col("Latitudes") > 40).select(pl.col("Values").mean()).collect()

forecast = gta.grib_dataset("forecast.grib2")
duckdb.sql("select avg(Values) from forecast where shortName = '2t' and Latitudes > 40")
```

Get the values at stations, from the nearest grid point or interpolated
([values at stations](https://gribtoarrow.readthedocs.io/en/latest/guide/stations/)):

```python
import polars as pl
from gribtoarrow import GribReader

stations = pl.DataFrame({"name": ["London", "Houston"], "lat": [51.51, 29.76], "lon": [-0.13, -95.37]})
reader = GribReader("forecast.grib2").with_locations(stations)
values = pl.concat(pl.from_arrow(m.get_data_with_locations()) for m in reader)
```

Convert a file to Parquet, in parallel ([writing Parquet](https://gribtoarrow.readthedocs.io/en/latest/guide/parquet/)):

```python
from gribtoarrow import GribReader

GribReader("forecast.grib2").to_parquet("forecast.parquet", single_file=True)
```

Download only the messages you need from a remote file ([remote files](https://gribtoarrow.readthedocs.io/en/latest/guide/remote/)):

```python
from gribtoarrow import GribReader

url = "https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.20261201/00/atmos/gfs.t00z.pgrb2.0p25.f024"
GribReader.from_url(url, where=r":TMP:2 m above ground:").to_parquet("t2m.parquet", single_file=True)   # 1 MB of 500 MB
```

Or use the [command line](https://gribtoarrow.readthedocs.io/en/latest/guide/cli/), without any Python:

```console
$ gribtoarrow info forecast.grib2 --where variable=2t
$ gribtoarrow points forecast.grib2 --locations stations.csv -o values.csv
```

## What else it does

- **Regions:** the grid points inside [shapes](https://gribtoarrow.readthedocs.io/en/latest/guide/shapes/) (GeoJSON, shapefiles, WKT), and [H3 hexagons](https://gribtoarrow.readthedocs.io/en/latest/guide/h3/).
- **Derived fields:** [de-accumulated precipitation, means and extremes](https://gribtoarrow.readthedocs.io/en/latest/guide/accumulations/), [wind](https://gribtoarrow.readthedocs.io/en/latest/guide/wind/),
  [precipitation type and snow](https://gribtoarrow.readthedocs.io/en/latest/guide/precipitation/), [humidity and temperature indices](https://gribtoarrow.readthedocs.io/en/latest/guide/humidity/).
- **Maps:** [2-D grids](https://gribtoarrow.readthedocs.io/en/latest/guide/grids/) for numpy, xarray and GeoTIFF, and [GeoArrow and GeoParquet geometry](https://gribtoarrow.readthedocs.io/en/latest/guide/geometry/).
- **Zarr:** [the same API for Zarr stores](https://gribtoarrow.readthedocs.io/en/latest/guide/zarr/), local or remote.
- **A table viewer:** [scroll, filter and sort millions of rows](https://gribtoarrow.readthedocs.io/en/latest/browsing/) in a terminal or a notebook.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/docs/images/grid_maps_dark.png">
  <img alt="Two maps drawn from to_numpy_grid. Left: GFS 0.25 degree on a globe over the North Atlantic, the 250 hPa jet stream shaded in blues with 500 hPa geopotential height contours tracing troughs and ridges. Right: HRRR 3 km Lambert conformal 2 m temperature over the United States on a diverging blue to red scale, cold in the northern plains and Great Lakes, hot in the southwest deserts and Florida." src="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/docs/images/grid_maps.png">
</picture>

Drawn from `to_numpy_grid()` by [docs/examples/grid_maps.py](https://github.com/hugopendlebury/gribtoarrow/blob/main/docs/examples/grid_maps.py).

## Performance

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/benchmarks/results/readme_speedup_dark.png">
  <img alt="How many times faster gribtoarrow is than xarray + cfgrib: opening and reading metadata 3.2x to 227x, full decode to Parquet 3.9x to 96x, 100,000 locations to Parquet 8.0x to 94x, on GFS, HRRR, a multi-grid file and a mixed regular + Lambert file" src="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/benchmarks/results/readme_speedup.png">
</picture>

Measured on NOAA GFS and HRRR files and two files with mixed grids:

- **Against xarray + cfgrib:** a full decode to Parquet is **3.9–96x** faster and the values at 100,000 locations **8.0–94x**
  (`to_parquet` on 8 threads against xarray's fastest configuration).
- **Against eccodes-python:** about the same speed for a full decode on one thread, and **111–294x** faster at 100,000 locations
  and on Lambert grids.
- **Memory:** **3–15x less** than xarray at 100,000 locations in one process.
- **Correct:** values are bit-identical to ecCodes on about 180 million points, and no message is dropped, merged or invented.

The method, every table and the cases where gribtoarrow is *not* faster are in
[Benchmarks](https://gribtoarrow.readthedocs.io/en/latest/about/benchmarks/).

## Contributing

[Building from source](https://gribtoarrow.readthedocs.io/en/latest/about/building/) has the requirements and how to run the tests, and
[How it works](https://gribtoarrow.readthedocs.io/en/latest/about/how-it-works/) describes the code. The documentation is in `docs/`; to preview it:

    uv run --no-project --with-requirements docs/requirements.txt zensical serve

## License

gribtoarrow is released under the [MIT License](https://github.com/hugopendlebury/gribtoarrow/blob/main/LICENSE).
