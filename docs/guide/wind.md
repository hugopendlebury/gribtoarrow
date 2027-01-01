# Wind speed and direction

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
