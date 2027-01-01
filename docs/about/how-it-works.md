# How it works

GRIB is read with the ECMWF [ecCodes](https://confluence.ecmwf.int/display/ECC) library, wrapped in C++17 and exposed to Python with
[nanobind](https://github.com/wjakob/nanobind). The data is built with a vendored copy of
[nanoarrow](https://arrow.apache.org/nanoarrow/) and handed over through the Arrow C data interface, so no Arrow C++ library is linked.

The main entry point is `GribReader(path)`. It is iterable and yields one `GribMessage` per message, and a message keeps its
eccodes handle alive for as long as you hold it. Fluent methods configure the reader:

- **`with_locations(table_or_csv)`** returns, for each location, the value at the nearest grid point.
    - The nearest point lookups are cached per grid, identified by `md5GridSection` where eccodes provides it. So messages that
        share a grid only pay for the lookup once, even in a file that mixes grids and GRIB editions.
    - **Regular grids** (`regular_ll` / `regular_gg`): a location must be inside the grid's lat/lon bounding box. The nearest point
        comes from eccodes' own search, run on a simple-packed copy of the message. Without the copy, eccodes would re-decode the field
        for every location.
    - **Other grids** (lambert, polar_stereographic, mercator, reduced_gg, space_view, ...) have no lat/lon box.
        - The nearest point is found with an exact k-d tree over the grid points, built once per grid. eccodes' own search on these
            grids is brute force: about 0.3 s per location on a 1.9 million point Lambert grid.
        - The result is the same point as eccodes gives, with the same indexes, `nearestlatitude` / `nearestlongitude` and `distance`
            in km on the message's earth radius. Equidistant ties go to the lowest index.
        - A location is inside the grid if its nearest point is close enough. For grids with a spacing in metres (`DxInMetres` /
            `DyInMetres`, or `Dx` / `Dy` in GRIB1) that means within 0.75 · √(Dx² + Dy²); for other grids, within 1.5 times the median
            grid spacing.
        - Rotated grids still use eccodes' search.
    - Locations outside a message's grid are dropped. `with_enabled_station_filtering(False)` turns this off, and a location outside
        the grid then raises a `GribException` instead of returning the value of a far away grid point.
    - Longitudes may be given in any convention (-180..180, 0..360, or further around): the lookup wraps them with
        `normalise_lonlat`, so -0.13 and 359.87 pick the same grid point on every grid. A latitude outside [-90, 90] is dropped
        like a location outside the grid (`invalid_lat="raise"` raises `ValueError` naming the column instead, and `"clamp"` looks it
        up at +-90). The `lat` / `lon` you passed are returned unchanged. `nearestlongitude` is the
        longitude of the grid point in [-180, 180) (`longitudes="file"`: as the file stores it, see [Output longitudes](../guide/coordinates.md#output-longitudes)).
    - A value equal to the message's `missingValue` is returned as null only when the message has a bitmap (see the `missing` setting for what to return instead).
- **`with_conversions(table_or_csv)`** applies arithmetic to every message with a matching `parameterId`, using `pyarrow.compute`.
- Every reader can be iterated any number of times: each `iter(reader)` (a `for` loop, `list()`, `to_table()` ...) starts a new pass from the first message. A pass is its own iterator, so `it = iter(reader); header = next(it); for m in it: ...` carries on after the first message; a pass abandoned for a later one raises `RuntimeError` if advanced, and `next(reader)` is deprecated (use `next(iter(reader))`). Each pass restarts at the first message; a source which cannot seek (e.g. a pipe) can be read once, a second pass raises `GribException`. `with_repeatable_iterator()` is deprecated and does nothing (it emits a `DeprecationWarning`; `repeatable=False` raises `ValueError`).

Release wheels and `pip install` builds release the GIL while decoding, so threads scale, and the bundled eccodes is built with
its thread support (`ENABLE_ECCODES_THREADS`). Thread safety:

- **Messages of one reader can be used concurrently**: any number of threads may call `get_data()` / `get_data_with_locations()` and the
    getters on different messages of the same reader at the same time, including while another thread iterates. The nearest point
    cache is shared and built once per grid. `GribReader.map` and `to_table` do this for you (see [Parallel decoding](../guide/parallel.md)).
- **Iterating a reader is sequential**: `next()` advances one file position. Concurrent calls are serialised, not parallel, and
    would split the messages between the threads.
- **Configure first**: call `with_locations`, `with_conversions` and `with_enabled_station_filtering` before
    any thread starts decoding. Changing them meanwhile is not supported.
- A message is not meant to be shared between threads while it is being decoded (though its getters are safe).
- If you build against your own eccodes, it must be configured with `-DENABLE_ECCODES_THREADS=ON` (the default is OFF) for
    concurrent decoding to be safe. `scripts/build_eccodes.sh` does this.
