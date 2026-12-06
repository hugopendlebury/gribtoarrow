## Goal

GribToArrow is a C / C++ project which uses C++17 and creates a python module to simplify working with files in the GRIB Format 
(GRIdded Binary or General Regularly-distributed Information in Binary form).

Under the hood it uses the ECMWF eccodes library. This is wrapped in C++ and exposed to python via nanobind and Apache Arrow (using the Arrow C data interface, so no Arrow C++ library is linked). If
you want a simple pythonic way to interact with GRIB data then give this module a try.

Having worked with Meteorologic data using the ECMWF tooling for a while I became familar with the structure of Grib files and many of the 
command line tools provided by ECMWF. However extracting the data was a pain due to having to rely on legacy c code written by someone who
had left the company a while ago and was poorly structured and lacking in tests. In addition the existing codebase was inflexible and 
required preprocessing and lots of glue at the shell level, meaning the main logic couldn't be tested particulary well due to
missing tools on the CI/CD servers and a black box executable program.

GribToArrow was created to overcome these problems. It can be installed using CMAKE or in a more pythonic way using poetry.

GribToArrow aims to abstract away the low level detail and create a python binding which exposes the data in arrow format. The Apache Arrow 
format is rapidly becoming a key component of most modern data eco-systems. Exposing the Grib data in a modern column based format allows for 
rapid high level development. Operations such as filtering, calculations, joining, aggregating, renaming, projecting, transposing and 
saving to files / databases becomes a breeze via the ease of integrating with high level libraries such as polars, pandas and duckdb. 
Additionally due to the way Apache Arrow is created the integration is typically known as zero copy meaning data can be passed between 
any tool which can read Apache Arrow at zero cost.

What does this mean in reality ? It means you can mix and match tools. If you start using this library with polars but find some functionality
is missing such as geospatial functions you can keep the existing logic in polars and pass the dataframe to a tool such as duckdb to perform
the geospatial elements of your processing and then pass this back to polars if required (At the time of writing geoparquet is a work in 
progress and once this is completed work on geopolars will commence. However duckdb has integrated many of the geospatial functions from postGIS).


The python module is comprised of the following:

gribtoarrow (Class)
    This class is equivalent to a reader object it implements an iterator to simplify data access.
    A fluent API is provided to allow for functionality such as adding locations of interest based on latitude / longitude. 

gribmessage (Class)
    This is an object which will be returned by each iteration of the iterator.
    This exposes methods such as getData(), getDataWithLocations() and many methods to get attribute values such as paramId, shortName etc..


A sample usage of the Library in python is given below. In this code a config CSV is read with polars.
The CSV contains a list of latitude / longitudes where we want to know the nearest equivalent values for those locations in the Grib file.
e.g. This might be a list of all the major world cities.
The polars table is converted to arrow and passed to the GribToArrow method which returns our reader / iterator object.
Next a simple list comprehension is used to extract all the details from every message and the results are saved to a parquet file.
As can been seen a lot of work was accomplished in just 14 lines of python. In addition to the low amount of code required
we also benefit from quick performance. 

```python
import polars as pl
from gribtoarrow import GribToArrow

locations = (
    pl.read_csv("/Users/hugo/Development/cpp/grib_to_arrow/locations.csv", has_header=False)
    .with_columns([pl.col('column_7').alias('lat'),pl.col('column_8').alias('lon')]
).to_arrow()

reader = ( 
    GribToArrow("/Users/hugo/Development/cpp/grib_to_arrow/big.grib")
        .withLocations(locations)
)
data = [pl.from_arrow(message.getDataWithLocations()) for message in reader]
df = pl.concat(data)
print(f"done all data extracted {len(df)} rows from grib")
df.write_parquet("/Users/hugo/Development/cpp/grib_to_arrow/output.parquet")
```

## Performance
The module is fast since it operates entirely in memory. In addition it releases the GIL to allow python threading. Currently it doesn't 
use threading in the C++ layer, this is because the author created the project using OSX and the default compiler on OSX doesn't include OMP, 
this can be done if required although for the reasons detailed below may not be needed. 
Since the main usage is from python it is anticipated that just releasing the GIL will be sufficient.
In addition since everything is extracted in memory and made available to arrow and hence the vast ecosystem of tools such as polars,
pandas and duckdb then multiprocessing and partitioning of files parquet can be utilised to also achieve a high degree of parallism.
A test on a 2023 MacBook Pro extracted 230 million rows from a concatenated grib and wrote this to a parquet file in 6 seconds.

## Core functionality

The main entry point is the GribReader class, which takes a string path to a grib file in the constructor.

In addition GribReader has a fluent API which includes the following methods :-

- withLocations -> Pass an arrow table to this function which includes the columns "lat" and "lon" and the results will be filtered to the 
nearest location based on the provided co-ordinates. e.g. You might have a grib file at 0.5 resolution for every location of earth. Logically a lot
of those locations will be at sea, so you could use this facility and specify a list of latitutdes and longitudes to restricte the amount of results
returned.

  Locations outside a message's grid are dropped (the default "station filtering"; `withEnabledStationFiltering(False)` turns this off).
  How "outside the grid" is decided depends on the grid type:
  - `regular_ll` / `regular_gg`: the location must be inside the grid's lat / lon bounding box.
  - Every other grid type (lambert, polar_stereographic, mercator, rotated_ll, reduced_gg, space_view, ...) has no lat / lon box, so
    a location is inside the grid if its nearest grid point is close enough. The nearest point is found with an exact k-d tree over the
    grid points (eccodes' own search is brute force, about 0.3 s per location on a 1.9 million point lambert grid), built once per grid.
    It is the same point as eccodes' (indexes, `nearestlatitude` / `nearestlongitude` and the eccodes `distance` in km), except that
    a tie between equidistant points goes to the lowest index and reduced grids are exact in the polar cap where eccodes isn't.
    Rotated grids still use eccodes. For grids with a spacing in metres
    (`DxInMetres` / `DyInMetres`, or `Dx` / `Dy` in GRIB1) the nearest point must be within 0.75 * sqrt(Dx^2 + Dy^2). For other grids
    it must be within 1.5 times the median nearest neighbour spacing, estimated from about 64 grid points. Locations which
    eccodes itself reports as "out of the grid area" are also outside.
  - With filtering disabled, a location outside the grid raises a `GribException` (for every grid type), rather than returning the
    value of a far away grid point.

  Location longitudes may be given as -180..180 or 0..360 (260 and -100 are the same place); the `lon` column you passed is returned unchanged.
  A value equal to the message's `missingValue` is only returned as null when the message has a bitmap.

  The nearest point lookups are cached per grid (identified by `md5GridSection` where eccodes provides it), so messages which
  share a grid, even in a file which mixes grids, only pay for the lookup once. `nearestlongitude` is the longitude eccodes reports
  for the grid point (0..360 for most GRIB2 grids, -180..180 for GRIB1 and some grids).

- withConversions -> Pass an arrow table with columns "parameterId", "addition_value", "subtraction_value", "multiplication_value", "division_value".
The values will be used to perform computations on the data. e.g. The underlying grib might contain a parameter where the data is in Kelvin but 
you want the values to be in Celcius. Passing a config table with these values will enable the conversions to be performed early in the data 
pipeline using the Apache Arrow Compute Kernel / module. See the tests folder for examples.

Grib reader is iterable so can be used in any for loop / generator / list comprehension etc..
Each iteratation of the reader will return a GribMessage. 

GribMessage also provides methods to get attribute based fields and the data.

## Installing

    pip install gribtoarrow

Wheels bundle eccodes (with its definitions embedded) and libaec, so eccodes does not need to be installed.
pyarrow (>= 14, any newer version) is a runtime dependency but only its Python API is used, so one wheel works with every
pyarrow release. On CPython >= 3.12 a single `cp312-abi3` wheel covers all Python versions; 3.10 and 3.11 have their own wheels.

### Zero dependency Arrow export

A `GribMessage` implements the [Arrow PyCapsule protocol](https://arrow.apache.org/docs/format/CDataInterfacePyCapsules.html)
(`__arrow_c_stream__`), so the data of a message (the same as `getData()`) can be handed straight to any consumer:

    pa.table(message)            # pyarrow
    pl.DataFrame(message)        # polars (pl.from_arrow(message) gives a Series of structs)
    duckdb.from_arrow(message)   # duckdb

`withLocations` and `withConversions` accept a csv path or anything exposing `__arrow_c_stream__`
(a pyarrow Table, a polars DataFrame, ...), e.g. `reader.withLocations(polars_df)`.

## Building from source

The build uses scikit-build-core, CMake, nanobind and a vendored copy of nanoarrow (`third_party/nanoarrow`);
neither Arrow C++ nor pyarrow is needed to build.
To build from source you need a C++17 compiler, CMake >= 3.26 and an eccodes install
(`brew install eccodes`, `apt-get install libeccodes-dev`, or build one with `scripts/build_eccodes.sh <prefix>`
and point CMake at it with `CMAKE_PREFIX_PATH=<prefix>` or `ECCODES_ROOT=<prefix>`).

    uv sync            # builds the extension into .venv (editable-style install) and installs dev/test deps
    uv run pytest      # run the test suite
    uv build           # build an sdist and a wheel into dist/ (not relocatable on its own)

If eccodes is installed somewhere unusual, e.g. `CMAKE_PREFIX_PATH=/usr/local uv sync`.

For the CMake option `GRIBTOARROW_SANITIZE` (ASan + UBSan) pass
`uv sync --config-setting=cmake.define.GRIBTOARROW_SANITIZE=ON`.

The code is split into a compiled core, `gribtoarrow._core` (`src/`, everything that needs eccodes; it builds Arrow data
with nanoarrow and exposes it through the PyCapsule protocol), and a Python layer (`gribtoarrow/_reader.py`, the public
`GribReader` / `GribMessage`) which uses pyarrow's Python API for csv reading, casting, conversions and assembling the tables.

### Release wheels

Relocatable wheels (manylinux_2_28 x86_64/aarch64, macOS arm64/x86_64; CPython 3.10, 3.11 and one abi3 wheel for >= 3.12) are
built with [cibuildwheel](https://cibuildwheel.pypa.io); configuration lives in `pyproject.toml` and the GitHub Actions
workflow in `.github/workflows/wheels.yml`. The cp312 build produces the abi3 wheel, which cibuildwheel then re-uses
(without rebuilding) to run the tests on the newer selected Pythons (3.13, 3.14). eccodes and libaec are built by
`scripts/build_eccodes.sh` and vendored into the wheel by auditwheel/delocate.

    uvx cibuildwheel --platform linux      # needs docker
    uvx cibuildwheel --platform macos

## Documention

    Doc string have been added to grib_to_arrow and it should be possible to generate documents using Sphinx.
