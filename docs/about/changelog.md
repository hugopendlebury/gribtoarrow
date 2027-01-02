# Changelog

## 0.4 (unreleased)

- **Lazy queries:** `scan_grib` (a polars `LazyFrame`) and `grib_dataset` (for DuckDB) decode only the messages a query needs. They take one
    file or several (a list or a pattern such as `"gfs.t00z.pgrb2.0p25.f*"`), with the path of each row if asked. On a URL the filter
    decides what is downloaded. See "Lazy queries".
- **Several files as one reader:** `gribtoarrow.open()` and `GribReader` take a list of files or a pattern, and `GribReader.from_url` a list
    of URLs. `to_table`, `to_parquet`, `map`, `summary` and `with_derived` work as for one file with all the messages. See "Getting started".
- **Ensemble statistics:** `ensemble_statistics` gives the mean, spread, extremes, percentiles and threshold probabilities over the members of
    an ensemble, from files, tables or Parquet. See "Ensemble statistics".
- **Weighted averages over places:** `weighted_mean` (`gribtoarrow mean` on the command line) gives one value for each zone, weighted by
    population, installed MW or any other column of the locations, or by area for shapes, with the share of the weight which had a value. See "Weighted averages over places".
- **`where` with a range:** `where(member=range(1, 31))` selects those values. Before, it selected nothing.
- **Heights of stations:** `gribtoarrow heights stations.csv` (`add_heights` in Python) adds the height of the ground to a table of locations,
    from a free map of the world. `with_locations(height="elevation")` then corrects the 2 m
    temperature for the difference from the height of the model's ground. See "Heights of stations" for why a forecast can be degrees off without it.
- **Faster `to_parquet`:** 1.5 to 1.9x faster with one worker, and `single_file=True` is now written in parallel: 4 to 9x faster at 8
    workers (HRRR, 324 M rows, from 35.6 to 4.0 s). The tables read from the files are the same.
- **Faster `to_parquet` for messages that share a grid:** the coordinates, or the locations and their nearest points, are encoded once
    per grid. 100,000 locations are written 1.1 to 2.1x faster at 8 workers and 1.5 to 3.9x faster with one, with less memory, and a
    full decode 1.4 to 1.7x faster with one worker.
- **Faster first lookup of locations on regular grids:** about 2.8x (GFS with 100,000 locations: 0.9 to 0.3 s), for every way of
    reading locations.
- **Locations and shapes without decoding the whole field:** complex packing (GFS, HRRR) is read as a stream of which only the values asked
    for are kept. 100,000 locations take up to 26 % less memory on 8 threads (GFS 497 to 368 MB), and 1,000 locations are read 2.4 to 4.1x faster from HRRR and GFS.
- **Faster simple packing:** `grid_simple` messages are decoded without eccodes, with the same bits: up to about 2x faster with a
    bitmap, 1.1 to 1.7x without, and no change for whole fields with complex or CCSDS packing (GFS, HRRR, ECMWF open data). See [Decoding without eccodes](benchmarks.md#decoding-without-eccodes).
- **Zarr reader:** `ZarrReader` reads Zarr v2 and v3 (including sharding) with blosc, zstd and zlib / gzip codecs, from local paths,
    HTTP(S), `gs://`, `s3://` and fsspec. `extract_points` fetches only the blosc blocks that hold the requested points. See
    "Reading Zarr".
- **`gribtoarrow.open()`:** one entry point for GRIB files, GRIB bytes, GRIB URLs and Zarr stores. Every reader yields `Field`
    objects and shares `where`, `map`, `to_table` and `to_parquet` (the `Field` and `FieldReader` protocols).
- **`where` pushdown:** conditions on `variable`, `valid_time`, `reference_time`, `step`, `level`, `level_type` and `member` are
    applied before decoding: to the coordinates of a Zarr store, and to the message metadata for GRIB (`GribReader.where`, new). `sel`
    selects Zarr dimensions by coordinate value.
- **Variable names:** `variable_names="canonical"`, `"noaa"`, `"eccodes"` or a mapping of your own adds a `variable` and a `units` column to `to_table` / `to_parquet`, so the same variable has one name whatever the source; `shortName` and the values are unchanged, and it is off by default. See [Variable names](../reference/names.md#variable-names).
- **Time windows:** fields have `start_step` and `step_type` (`instant`, `accum`, `avg`, `max`, `min`: ecCodes `startStep` / `stepType`, or CF `cell_methods` / cfgrib's `GRIB_stepType` on Zarr), and `GribMessage.get_step_range()` gives the `stepRange` (`0-6`). `to_table` / `to_parquet` have a new `startStep` column after `step`, so a `0-6` and a `5-6` accumulation with the same end step can be told apart, and `where(step_type="accum")` / `where(start_step=...)` select on them before decoding. `step` is the end of the window.
- **De-accumulation:** `reader.with_derived(gta.deaccumulated("tp"))` yields the amount in each window next to the messages, whether the file has run totals (ECMWF), 6 hour buckets (GFS, finding the previous step's file in the same directory) or both (HRRR). It streams, decoding each derived field's inputs by byte offset only when asked, and never differences across a missing step (`on_gap=`). `averaged` and `combined_extremes` do the same for means and max / min. `deaccumulate`, `time_mean` and `time_extremes` collect the derived fields into a table. `time_mean(source, "2t", interval=24, method="time" | "midrange" | "both")` gives daily mean temperature as the time mean of the instantaneous fields (`avg_2t`), as `(max + min) / 2` of the max / min fields (`midrange_2t`), or both. See [Accumulations, time means and extremes](../guide/accumulations.md). `degree_days` / `time_degree_days` turn the daily mean temperature into heating or cooling degree days (`hdd_2t`, `cdd_2t`) for any base in degC, degF or K.
- **Derived thermodynamic variables:** `relative_humidity` / `dewpoint` (and their `*_fields` streaming forms) pair temperature with dewpoint, relative humidity or specific humidity (with the level's pressure or a pressure field), using the IFS's saturation vapour pressure over water, ice or the mixed phase. `wind_chill` (JAG/TI index of the NWS and Environment Canada, from 2t and 10u / 10v or a wind speed; null above 10 degC or at 4.8 km/h and less) and `heat_index` (NWS algorithm, from 2t with 2r or 2d) follow the same pattern, as do `apparent_temperature` (Steadman as the BoM, or the NWS: wind chill, heat index, else the temperature), `potential_temperature` and `equivalent_potential_temperature` (Bolton 1980), with the array functions `mixing_ratio_from_specific_humidity` and `specific_humidity_from_mixing_ratio`. See [Humidity, temperature indices and potential temperature](../guide/humidity.md).
- **`NearestIndex`:** the exact k-d tree for nearest grid points is now grid-agnostic (curvilinear and unstructured grids too) and exported for direct use. `NearestIndex.query_k` gives the k nearest grid points of each query.
- **Station helpers:** `with_locations` (and `ZarrReader.extract_points`) take `nearest="valid"` (the nearest grid point that has a value, within `max_distance`), `neighbours=k` (with a `rank` column) and `interpolate="idw"`. See [Station helpers](../guide/stations.md#station-helpers). These helpers are inspired by polarsgeotools (https://github.com/hugopendlebury/polarsgeotools).
- **Bilinear interpolation:** `with_locations(interpolate="bilinear")` (also `ZarrReader.extract_points`, `TableReader` and `points --interpolate bilinear`) interpolates between the corners of the grid cell, on regular and reduced lat / lon and Gaussian grids. `with_h3(method="bilinear")` now uses it; the inverse distance weighting it gave before is `method="idw"`, which also works on projected grids. See [Station helpers](../guide/stations.md#station-helpers).
- **Coordinate normalisation:** new `gribtoarrow.normalise_lonlat(lat, lon, lon_range=..., invalid_lat=...)` wraps longitudes into [-180, 180) or [0, 360) and handles a latitude outside [-90, 90] (raise, clamp or null). `with_locations` uses it for the lookups; a new `invalid_lat="drop" | "raise" | "clamp"` option says what happens to a location whose latitude is outside [-90, 90] (default `"drop"`, as before). A location on the antimeridian is now found whether it, or the grid's edge, is written 180 or -180. See [Latitude and longitude](../guide/coordinates.md).
- **Missing points in whole grids are null (breaking):** `get_data()` (so `to_table`, `to_parquet`, `__arrow_c_stream__` and the derived fields) now gives null for points missing under a GRIB bitmap, as `get_data_with_locations()` already did, instead of the message's `missingValue` (e.g. 9999). Without a bitmap a value equal to `missingValue` is data and stays. The key is read per message. `to_numpy_grid`, `to_xarray` and `to_geotiff` still give NaN / nodata there. Code which compared `Values` with 9999 should use `is_null()` / `null_count`. The new `missing` setting chooses the replacement: `missing="file"` gives the file's `missingValue` as before, `missing=-999.0` your own value (`get_defaults()`, `set_defaults`, `settings`, `GRIBTOARROW_MISSING`; see [Missing points](../reference/settings.md#missing-points)).
- **Output longitudes:** every longitude of a grid point in the output (`Longitudes`, `nearestlongitude`, the `longitude` of shapes) is now in [-180, 180) by default, whatever the file uses (GRIB2 grids came back 0..360). `longitudes="file"` (per call, or `set_longitudes` / the `longitudes` context manager for the process) gives the earlier output, and `"both"` adds the file's value as `FileLongitudes` / `nearestfilelongitude` / `file_longitude`. Lookups are unchanged. A Zarr latitude coordinate in radians, a colatitude, a rotated pole `grid_latitude` or with values beyond +-90 now raises `ValueError` (`coords=` replaces it). See [Output longitudes](../guide/coordinates.md#output-longitudes).
- **Local time:** `with_locations(local_time=True)` appends `timezone` and `local_datetime` columns. New module `gribtoarrow.timezones` (`lookup`, `to_local`); `lookup` needs the optional extra `gribtoarrow[timezones]` (tzfpy).
- **Geometry:** `geometry="point"` or `"wkb"` on `to_table`, `to_parquet`, `extract_points` and `extract_shapes` adds a GeoArrow `geometry` column, and `to_parquet` writes GeoParquet. New module `gribtoarrow.geometry` (`add_geometry`, `points`, `geometry_field`). See [Geometry for maps and GIS](../guide/geometry.md).
- **Conservative H3 remapping:** `to_table` / `to_parquet(h3_resolution=..., h3_method="conservative")` and `convert --h3-method conservative` give one row per hexagon with the area-weighted mean of the grid cells overlapping it and a `coverage` column, so area-weighted totals are conserved (precipitation, fluxes). `gribtoarrow.h3` gets `conservative_weights`, `remap_conservative`, `cell_area_km2` and `pentagons`. See [H3 hexagons](../guide/h3.md).
- **H3 hexagons:** `to_table` / `to_parquet(h3_resolution=...)` (an integer or `"auto"`) and `convert --h3-resolution` add a `uint64` `h3` column; `with_h3(cells_or_shapes)` reads the values at the centres of hexagons. New module `gribtoarrow.h3` (`cells`, `add_h3`, `suggest_h3_resolution`, `cells_in_shapes`, `to_string`), built on the H3 C library (v4.6, vendored). See [H3 hexagons](../guide/h3.md).
- **Shapes:** `with_shapes` selects the grid points inside GeoJSON, shapefile, WKT / WKB or `__geo_interface__` polygons, for GRIB and Zarr, with labels, properties, `if_empty` and `cells=` ("centre", "touched" or "fraction"). `ZarrReader.extract_shapes` is the batched form. Shapefiles need the optional extra `gribtoarrow[shapes]` (pyshp). See [Selecting regions with shapes](../guide/shapes.md).

## 0.3

0.3 is a rewrite of the internals; existing code keeps working unchanged.

- **Pythonic API and type hints:** every public method of `GribReader` and `GribMessage` now has a snake_case name
    (`get_data`, `with_locations`, `try_get_key`, ...) with full type hints and docstrings, and the package ships `py.typed`.
    The old camelCase names (`getData`, `withLocations`, ...) are kept as aliases, including their old keyword argument
    names (`getNumericParameterOrDefault(parameterName=..., defaultValue=...)`), so existing code runs unchanged.
- **Build and packaging:**
    - Poetry, `setup.py` and `build.py` are replaced by uv + scikit-build-core.
    - pybind11 is replaced by nanobind with the stable ABI.
    - Arrow C++ is replaced by nanoarrow and the PyCapsule protocol.
    - The result is wheels for Linux and macOS on both CPU architectures, one wheel for every Python >= 3.12, and support for any
        pyarrow >= 14. Before, a wheel only worked with one CPU, one Python version, one libc and one pyarrow build.
- **Memory and lifetime:** all manual `malloc` / `new` are now RAII. This fixes leaks in `get_data()`, `get_data_with_locations()`,
    the string getters and the reader's file handle. Messages stay valid after iteration, and `break` mid-loop is safe.
- **Correctness:**
    - eccodes errors raise Python exceptions instead of exiting the process.
    - Dates are timezone independent.
    - Longitude handling and multi-chunk location tables are fixed.
    - The 65,535 location limit is removed.
    - The first matching conversion now wins.
    - Missing values come from eccodes' bitmap instead of a hard-coded 9999.
- **Locations:**
    - Every grid type is supported, with a fast exact nearest search on non-regular grids.
    - Results are cached per grid, so files mixing grids and GRIB editions are handled correctly.
    - Nearest-point extraction is up to 95x faster on large location sets.
    - 0..360 longitudes are accepted.
    - `try_get_key` returns the key's native type.
- **Parallel decoding:** `GribReader.map(func, max_workers=...)` and `GribReader.to_table(max_workers=...)` decode messages in a thread
    pool (up to 5x faster on 8 cores), and messages of one reader can now be used from several threads. The reader's old "one reader per
    thread" rule is gone. The bundled eccodes is built with `ENABLE_ECCODES_THREADS`, and the coordinates of a grid are computed once
    and shared by all messages with that grid, which also speeds up `get_data()` in a plain loop.
- **Parquet export:** `GribReader.to_parquet` decodes and writes in parallel (a Parquet file per worker thread, optional hive
    partitions, an optional normalized layout, atomic output), see [Write Parquet in parallel](../guide/parquet.md#write-parquet-in-parallel).
- **Memory and remote reads:** `GribReader.from_bytes` reads GRIB from memory, and `GribReader.from_url` / `from_ranges` download only
    the messages you select through a wgrib2 `.idx` or ECMWF `.index` file (`gribtoarrow.read_index`).
- **CI:** GitHub Actions runs the tests on Linux, macOS and Windows, builds every wheel and publishes on tags.
