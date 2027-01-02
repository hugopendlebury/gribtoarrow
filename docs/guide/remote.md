# Remote GRIB files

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

## Compared with xarray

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
| Many files or runs as one dataset | a list of URLs as one reader | via `open_mfdataset` | per call | yes, the main strength |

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
