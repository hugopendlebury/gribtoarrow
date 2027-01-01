# Zarr stores

## One API for GRIB and Zarr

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
`format="zarr"` to skip the detection. See [Reading Zarr](#reading-zarr).

```python
import gribtoarrow

for source in ("forecast.grib2", "era5.zarr"):
    reader = gribtoarrow.open(source)          # GribReader for the first, ZarrReader for the second
    print(type(reader).__name__, next(iter(reader)).variable)
```

## Reading Zarr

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

### Points over time: ARCO-ERA5 2 m temperature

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

### 3-D variables at levels

```python
reader = gribtoarrow.open("gs://gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3",
                          variables="temperature")
table = (reader
         .where(level=[500, 850], valid_time=slice(datetime(2020, 1, 1), datetime(2020, 1, 1, 6)))
         .extract_points(locations))
```

`level=` takes a value or a list, and `level_type=` is available for stores that have more than one kind of level. Without `level=`,
every level of the variable is read: on ARCO each 3-D hour holds 37 levels and is 85 MB compressed, so select levels first.

### One day to Parquet

```python
result = (gribtoarrow.open("gs://gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3",
                           variables=["2m_temperature", "10m_u_component_of_wind", "10m_v_component_of_wind"])
          .where(valid_time=slice(datetime(2020, 1, 1), datetime(2020, 1, 2)))
          .to_parquet("era5_day/", max_workers=4))
print(result.rows, result.messages, result.files[:2])
```

The files are written the same way as for GRIB (see [Write Parquet in parallel](parquet.md#write-parquet-in-parallel)): long layout by default, with
`partition_by=`, `single_file=`, compression and the other options of `to_parquet`.

### `sel` and `where`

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

### Remote stores, credentials and projected grids

```python
# anonymous gs:// and s3:// work as they are; for credentials use fsspec options
reader = gribtoarrow.open("s3://my-bucket/era5.zarr", storage_options={"key": "...", "secret": "..."})

# a store whose arrays are stored below a group, restricted to some variables
reader = gribtoarrow.ZarrReader("https://example.org/model.zarr", group="forecast", variables=["t2m", "u10"])

# projected stores without latitude / longitude arrays (HRRR): pass the grid, in the C order of (y, x); the same replaces a
# latitude coordinate that is not one in degrees north (radians, colatitude, rotated pole), which otherwise raises
reader = gribtoarrow.open("hrrr.zarr", coords={"latitude": lat2d, "longitude": lon2d})
```

### `partial_threshold` and `cache_bytes`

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

### Compared with xarray, zarr-python and TensorStore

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
