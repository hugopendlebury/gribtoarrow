# Latitude and longitude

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

## Output longitudes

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
