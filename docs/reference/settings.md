# Settings and missing points

## Settings

Six settings have defaults you can change without touching every call:

| Setting | Values | Library default | Environment variable | Used by |
|---|---|---|---|---|
| `longitudes` | `"normalised"`, `"file"`, `"both"` | `"normalised"` | `GRIBTOARROW_LONGITUDES` | every table with a grid longitude (see [Output longitudes](../guide/coordinates.md#output-longitudes)) |
| `names` | `"legacy"`, `"v1"` | `"legacy"` | `GRIBTOARROW_NAMES` | the column names (see [Column names](names.md#column-names)) |
| `missing` | `"null"`, `"file"` or a number | `"null"` | `GRIBTOARROW_MISSING` | what a point missing under a GRIB bitmap holds in the tables (see [Missing points](#missing-points)) |
| `variable_names` | `"off"`, `"eccodes"`, `"noaa"`, `"canonical"` or a mapping | `"off"` | `GRIBTOARROW_VARIABLE_NAMES` (not a mapping) | the `variable` and `units` columns of `to_table`, `to_parquet` and `extract_*` (see [Variable names](names.md#variable-names)) |
| `max_workers` | an integer >= 1 | automatic (CPUs, at most 32) | `GRIBTOARROW_MAX_WORKERS` | threads of `map`, `to_table`, `to_parquet` and the derived streams |
| `prefetch` | an integer >= 1 | `2 * max_workers` | `GRIBTOARROW_PREFETCH` | messages `map` keeps in flight |

Where a value comes from, highest precedence first:

1. the argument of the call: `reader.to_table(longitudes="file")`;
2. the reader's own setting: `gta.open(path, names="v1")`, `GribReader(path, longitudes="file")` (also `ZarrReader`,
    `from_bytes`, `from_url`, `from_ranges`). Every copy a reader makes (`where`, `with_*`, `extract_*`, the readers
    `with_derived` and the window functions open next to it) keeps it, and so do the messages and fields it hands out;
3. a `with gta.settings(...)` block, for the current thread or asyncio task only (the worker threads of `map` started
    inside the block see it);
4. the process wide `gta.set_defaults(...)` (`set_longitudes` and `set_column_names` are wrappers of it);
5. the environment variable, read once when `gribtoarrow` is imported (an empty value counts as unset; an invalid one
    raises `ValueError` at import, naming the variable);
6. the library default.

```python
import gribtoarrow as gta

gta.set_defaults(names="v1", max_workers=8)       # the whole process
with gta.settings(longitudes="file"):             # a block (this thread / task)
    table = gta.open("forecast.grib2").to_table()
reader = gta.open("forecast.grib2", names="legacy")   # this reader, whatever the process says
gta.get_defaults()   # {"names": Setting(value="v1", source="set_defaults"), ...}: the effective values and their source
```

`get_defaults()` gives the value a call without a reader would use, and where it came from: `"settings"` (a block),
`"set_defaults"`, `"env"` or `"default"`. `longitudes()` and `column_names()` are now blocks like `settings(...)`: per
thread, where they used to be process wide. The `gribtoarrow` command runs in the same process, so the environment
variables apply to it (`GRIBTOARROW_NAMES=v1 gribtoarrow convert ...`).

## Missing points

A point missing under a GRIB bitmap (a land / sea mask, say) is **null** in every table. The `missing` setting chooses what
the tables hold there instead:

- `"null"` (the default): null. Nothing extra is done: the output is as zero copy as it was.
- `"file"`: the field's own marker. For GRIB it is the message's `missingValue` (9999 unless the file says otherwise), read
    per message, so a file with different markers gives each its own. For Zarr it is the variable's `_FillValue` or
    `missing_value` attribute, as stored (in packed units if the variable has `scale_factor` / `add_offset`); a variable
    without one stays null. A `TableReader` has no marker, so `"file"` is the same as `"null"` there. Derived windows have none
    either (their output stays null).
- a number (`int` or `float`, finite, not a `bool`): that value, e.g. `missing=-999.0` or `missing=0`.

```python
table = gta.open("mask.grib").to_table(missing="file")        # one call
reader = GribReader("mask.grib", missing=-999.0)                # a reader, and what it makes
with gta.settings(missing=0): ...                                # a block;  GRIBTOARROW_MISSING=file  in the environment
```

It takes the same layers as the other settings (argument of the call, reader, `settings`, `set_defaults`, environment, in that
order). The call argument exists on `get_data`, `get_data_with_locations` and `get_data_in_shapes` of messages, fields and
derived fields, on `to_table` and `to_parquet`, and on `extract_points` / `extract_shapes`. The readers (`GribReader`,
`GribReader.from_bytes` / `from_url` / `from_ranges`, `ZarrReader`, `TableReader`) and `gta.open` take it as a reader
setting; the window functions (`deaccumulate`, `time_mean`, `time_extremes`, ...) follow the first reader's setting. The
columns it applies to are the value column (`Values`, or `value`). Rows of the locations and shapes tables whose location has no
grid point (nothing within `max_distance`) stay null: they are not missing points, they have no point. An
`interpolate="idw"` row whose neighbours are all masked is a missing point (at the nearest neighbour) and is replaced. `to_numpy_grid`,
`to_xarray` and `to_geotiff` are not affected (NaN, or your `nodata`), and neither are the computed columns of `wind_*`,
`precip_*` and the thermodynamic functions (their nulls are results, not marker values). Derived fields and windows are
computed with the points missing (a missing point stays missing) and the replacement is applied to their output only.
