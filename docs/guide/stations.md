# Values at stations

## Values at locations (nearest grid point)

Pass a table with `lat` and `lon` columns: a pyarrow table, a polars DataFrame, anything exposing `__arrow_c_stream__`, or a
path to a CSV file. Any extra columns (here `name`) are passed through to the output.

```python
import polars as pl
from gribtoarrow import GribReader

locations = pl.DataFrame({
    "name": ["London", "Houston", "Denver"],
    "lat": [51.51, 29.76, 39.74],
    "lon": [-0.13, -95.37, 255.01],   # any longitude: wrapped to the same point (see "Latitude and longitude")
})

reader = GribReader("hrrr.t00z.wrfsfcf00.grib2").with_locations(locations)
df = pl.concat(pl.from_arrow(m.get_data_with_locations()) for m in reader)
```

Each row has the location's own columns (plus a `surrogate_key`), then `parameterId`, `modelNo`, `forecast_date`, `datetime`,
the `distance` (km) to the chosen grid point, `nearestlatitude`, `nearestlongitude` and `value`. On the HRRR file above, London
is outside the HRRR grid, so it is dropped.

The value is that of the model's ground, which in valleys and mountains can be hundreds of metres from the height of the station: see
[Heights of stations](heights.md).

For one value for a zone or portfolio instead of one for each station, see [Weighted averages over places](weighted.md).

## Station helpers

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
| `height="elevation"` | none | corrects the 2 m temperature for the height of the station, a column in metres: see [Heights of stations](heights.md) |

`nearest="valid"` takes the value of the nearest of the 48 nearest grid points (or of `neighbours` points, if that is more)
that has a value, within `max_distance`. It is evaluated per field, as the masks of two fields can differ. The
[masked field](https://github.com/hugopendlebury/gribtoarrow/blob/main/tests/missing_values.grib) below has about 30% of its grid points missing, and the nearest cell of this station is one of them.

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
