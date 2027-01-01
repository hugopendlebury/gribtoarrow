# Maps and 2-D grids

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

## 2-D grids (numpy)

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
