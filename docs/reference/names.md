# Column and variable names

## Column names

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

## Variable names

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
- It is a setting like the others (see [Settings](settings.md#settings)), off by default. On the command line:
    `gribtoarrow convert forecast.grib2 --variable-names canonical -o out.parquet`.
- `wind`, `deaccumulate` and the other functions which compute a new variable do not add the columns, and leave them out
    of their result if the table you give them has them. After a query (DuckDB, polars) they can't recognise the
    columns: drop `variable` and `units` first.
