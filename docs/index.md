# gribtoarrow

gribtoarrow reads weather data in GRIB (GRIB1 and GRIB2) and Zarr and gives it to you as [Apache Arrow](https://arrow.apache.org)
tables, ready for polars, pandas, DuckDB or Parquet.

```
pip install gribtoarrow
```

```python
from gribtoarrow import GribReader

for message in GribReader("forecast.grib2"):
    print(message.get_short_name(), message.get_step(), message.get_data().num_rows)
```

!!! note "Versions"
    These pages describe the development version, which becomes 0.4. PyPI still has 0.1.13, which lacks most of what is described here:
    until 0.4 is released, [build it from source](about/building.md). The [changelog](about/changelog.md) lists what is new.

## What do you want to do?

| Task | Guide |
|---|---|
| Read a first file | [Getting started](getting-started.md) |
| See what a file holds | [Summary of a file](guide/summary.md) |
| Look through the rows, filter and sort them | [Table viewer](browsing.md), in a terminal or a notebook |
| Get the values at stations | [Values at stations](guide/stations.md) |
| Average over a country or a catchment | [Regions and shapes](guide/shapes.md), [H3 hexagons](guide/h3.md) |
| Turn accumulated rain into hourly rain | [Accumulations, time means and extremes](guide/accumulations.md) |
| Draw a map | [Maps and 2-D grids](guide/grids.md), [Geometry for maps and GIS](guide/geometry.md) |
| Query a file with polars or SQL | [Lazy queries](guide/lazy.md) |
| Download only part of a remote file | [Remote GRIB files](guide/remote.md), [Zarr stores](guide/zarr.md) |
| Convert files to Parquet | [Writing Parquet](guide/parquet.md), [Command line](guide/cli.md) |
| Use it from a shell script or an AI agent, with JSON output | [For scripts and agents](guide/cli.md#for-scripts-and-agents) |
| Look up a class or a function | [API reference](reference/api/readers.md) |

![Two maps drawn from gribtoarrow grids: the 250 hPa jet stream over the North Atlantic, and 2 m temperature over the United States](images/grid_maps.png#only-light)
![Two maps drawn from gribtoarrow grids: the 250 hPa jet stream over the North Atlantic, and 2 m temperature over the United States](images/grid_maps_dark.png#only-dark)

gribtoarrow is released under the [MIT License](https://github.com/hugopendlebury/gribtoarrow/blob/main/LICENSE).
