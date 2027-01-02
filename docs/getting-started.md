# Getting started

## Installing

    pip install gribtoarrow      # or: uv add gribtoarrow

The wheels bundle eccodes 2.41 (with its definitions embedded) and libaec, so eccodes does not need to be installed.

| | |
|---|---|
| Platforms | manylinux_2_28 x86_64 and aarch64 (glibc >= 2.28), macOS arm64 and x86_64, Windows x86_64 |
| Python | 3.10, 3.11, and a single `cp312-abi3` wheel that covers every CPython >= 3.12 |
| Runtime dependency | `pyarrow>=18`. Only its Python API is used, so any newer pyarrow works |

## Read every message

```python
from gribtoarrow import GribReader

for message in GribReader("gfs.t00z.pgrb2.0p25.f000"):
    table = message.get_data()   # pyarrow Table: Latitudes, Longitudes, Values (float64; null where missing under a bitmap)
    print(
        message.get_grib_message_id(), message.get_edition_number(), message.get_short_name(),
        message.get_parameter_id(), message.get_step(), message.get_chrono_date(), table.num_rows,
    )
```

A message has getters for its common keys, plus generic access to any eccodes key:

```python
message.try_get_key("typeOfLevel")                    # 'surface'  (None if the key doesn't exist)
message.try_get_key("level")                          # 0          (int, float or str: the key's native type)
message.get_numeric_parameter_or_default("bitmapPresent", 0)
message.get_string_parameter_or_default("gridType", "unknown")
```

## Read several files

A forecast is often a file for each step. Pass a list, or a pattern (`**` matches directories):

```python
import gribtoarrow as gta

reader = gta.open("gfs.t00z.pgrb2.0p25.f*")          # or GribReader(["f000.grib2", "f003.grib2"])
reader.with_locations(stations).to_parquet("out/")
```

The reader gives what it would for one file with all the messages:

- **`message_id`** runs on from file to file, so it still identifies a message. (In [lazy queries](guide/lazy.md#several-files), which
    may leave files unread, it starts at 0 in each.)
- **Order:** that of the list, or of the names for a pattern. A pattern leaves out `.idx` and `.index` files.
- **The nearest points** of a grid are computed once for all the files, which are opened one at a time.
- **Derived fields** ([accumulations, means and extremes](guide/accumulations.md)) take their inputs from any file of the list. Files
    next to them are only looked at with `search="directory"`.
- **URLs:** `gta.open([url1, url2], where=":TMP:2 m above ground:")` downloads the matching messages of each, and leaves out a file
    without any.

## Hand a message to polars, duckdb or pyarrow (zero copy)

A `GribMessage` implements the [Arrow PyCapsule protocol](https://arrow.apache.org/docs/format/CDataInterfacePyCapsules.html)
(`__arrow_c_stream__`), so the data of a message (the same as `get_data()`) can be given directly to any Arrow consumer:

```python
import duckdb
import polars as pl
import pyarrow as pa

pa.table(message)
pl.DataFrame(message)
duckdb.sql("select avg(Values) from message")
```

## Filter by key before decoding

Only `get_data()` / `get_data_with_locations()` decode the values. Reading keys is cheap, so filter on keys first:

```python
two_metre_temperature = [
    m.get_data() for m in GribReader("gfs.grib2")
    if m.get_short_name() == "2t" and m.get_step() <= 24
]
```

## Read GRIB from memory

`GribReader.from_bytes` takes `bytes`, a `bytearray`, a `memoryview` or anything else with the buffer protocol: one or
several concatenated GRIB1 / GRIB2 messages. It behaves exactly like a reader of a file (locations, conversions, repeated
iteration, Arrow export). The bytes are copied, so the source can be changed or freed straight away. Empty or non-GRIB
bytes raise `GribException`.

```python
from gribtoarrow import GribReader

for message in GribReader.from_bytes(response.content):
    print(message.get_short_name(), message.get_data().num_rows)
```

## Unit conversions

```python
import pyarrow as pa

conversions = pa.table({
    "parameterId":          [167,    228],     # 2 m temperature, total precipitation
    "addition_value":       [None,   None],
    "subtraction_value":    [273.15, None],    # Kelvin -> Celsius
    "multiplication_value": [None,   1000.0],  # m -> mm
    "division_value":       [None,   None],
    "ceiling_value":        [None,   None],
})
reader = GribReader("era5.grib").with_conversions(conversions)
```

The first non-null operation in a row is applied to every message with that `parameterId`.

## Names and types

The API is snake_case and fully type hinted (the package ships `py.typed`). The older camelCase names (`getData`, `withLocations`,
`tryGetKey`, ...) are kept as aliases and keep working; the [API reference](reference/api/readers.md) lists the snake_case ones.
