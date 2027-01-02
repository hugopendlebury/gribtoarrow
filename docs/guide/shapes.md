# Regions and shapes

`with_shapes` selects the grid points inside polygons, instead of the whole grid: a country, a catchment or a box. The
result is long format, one row per (shape, grid point), so a regional mean is a single `group_by` (see the recipe below).

Shapes can be given as:

| Input | Example | Needs |
|---|---|---|
| GeoJSON file, text or dict (Geometry, Feature or FeatureCollection) | `"regions.geojson"`, `{"type": "Polygon", ...}` | nothing |
| shapefile `.shp` or `.zip` | `"regions.shp"` | `pip install "gribtoarrow[shapes]"` (pyshp) |
| `{label: shape}` mapping | `{"Norway": geometry, "Sweden": geometry}` | nothing; the keys are the labels |
| any object with `__geo_interface__` | a shapely geometry, a GeoPandas GeoDataFrame | nothing |
| WKT or WKB | `"POLYGON((...))"`, bytes | shapely |
| a list of any of these | `[shape_a, shape_b]` | |

Only Polygon and MultiPolygon shapes are accepted. Coordinates are WGS84 longitude and latitude. A projected coordinate
system (in a .prj, or a GeoDataFrame's `crs`) is reprojected when pyproj is installed, otherwise it raises ValueError.

```python
from gribtoarrow import GribReader

reader = GribReader("tests/ecmwfaifs0h.grib").with_shapes(
    "tests/data/shapes/basic.geojson", label="name", properties=True
)
table = reader.to_table()
```

`label` is the name of a property holding the label of each shape, or one label per shape. By default it is the key of a
mapping, else the feature `id` (if every feature has one), else the position of the shape. Labels need not be unique,
`shape_id` is. `properties=True` passes all the properties of the shapes as columns, or `properties=["code"]` gives some of them.

The columns are:

| Column | Meaning |
|---|---|
| `shape_id` | `uint32`, the position of the shape in the input |
| `shape` | the label (dictionary encoded) |
| `fraction` | `float32`, only with `cells="fraction"`: the part of the cell inside the shape, placed after `shape` |
| the properties | only with `properties=` |
| `parameterId`, `modelNo`, `forecast_date`, `datetime` | as for `get_data_with_locations` (`parameterId` and `modelNo` are null for Zarr) |
| `latitude`, `longitude` | the grid point |
| `value` | null where missing; conversions applied |

The rows are ordered by `shape_id`, then by grid point. A point inside two shapes gives a row for each. A shape with no grid point
inside it (a small island) gets the grid point nearest to its representative point with `if_empty="nearest"` (the default),
so every shape appears in the result. `if_empty="skip"` drops it.

## Which cells count as inside: `cells=`

`cells=` says which grid cells belong to a shape. The default is `"centre"`: a cell is inside when its centre, the grid point,
is inside the shape. `"touched"` and `"fraction"` need a grid with a 2-D layout (regular or Gaussian lat/lon, Lambert, polar
stereographic, or a 2-D Zarr grid); other grids raise ValueError, so use `"centre"` for them.

| `cells=` | A cell is in the shape when | Extra column | Other tools |
|---|---|---|---|
| `"centre"` (**default**) | its centre (the grid point) is inside the shape | none | regionmask (its default), rasterio with `all_touched=False` |
| `"touched"` | the cell and the shape overlap with positive area. A border cell belongs to every shape it overlaps | none | rasterio with `all_touched=True` |
| `"fraction"` | as `"touched"` | `fraction`: the exact share of the cell area inside the shape | exactextract, xESMF, xagg |

Under `"touched"` and `"fraction"` a border cell appears once in each shape it overlaps, so counting rows counts such cells more
than once. With `"fraction"` the fractions of a cell add up to 1 over a tiling of shapes, so the weighted mean below is exact.

The boundary rule for `"centre"`: a point exactly on an edge shared by two shapes belongs to exactly one of them. A tiling of
shapes (countries, say) never counts a grid point twice. Overlapping shapes do count a point twice, once per shape.

## Zarr

`ZarrReader` has the same method, and `extract_shapes` is the batched form (like `extract_points`). Only the blocks holding the
grid points inside the shapes are read, for all the fields at once. It takes `variables=` and conditions on the fields, as `where` does:

```python
from gribtoarrow import ZarrReader

store = "tests/data/zarr/stores/era5_like_v2.zarr"
table = ZarrReader(store).extract_shapes("tests/data/shapes/basic.geojson", variables="2m_temperature", label="name")
```

## Area-weighted mean

`gribtoarrow.weighted_mean(reader)` gives the area-weighted mean of each shape: see [Weighted averages over places](weighted.md). It also
knows the area of the cells of projected and reduced grids. The recipe below does the same for regular latitude / longitude grids.

Grid points near the poles are close together, so a plain mean over the points is biased towards high latitudes. Weight each point
by cos(latitude), and by its `fraction` when there is one:

    mean = sum(value * f * cos(lat)) / sum(f * cos(lat))

with `f = 1` for `cells="centre"`. Drop the null values first: otherwise their weights stay in the denominator.

polars:

```python
import polars as pl
from gribtoarrow import GribReader

points = GribReader("tests/ecmwfaifs0h.grib").with_shapes(
    "tests/data/shapes/basic.geojson", label="name", cells="fraction"
).to_table()

w = pl.col("fraction") * pl.col("latitude").radians().cos()    # cells="centre": use pl.lit(1.0) for the fraction
means = (
    pl.from_arrow(points)
    .filter(pl.col("value").is_not_null())
    .group_by("message_id", "shape")
    .agg(((pl.col("value") * w).sum() / w.sum()).alias("mean"))
)
```

duckdb, on the same table:

```python
import duckdb
from gribtoarrow import GribReader

points = GribReader("tests/ecmwfaifs0h.grib").with_shapes(
    "tests/data/shapes/basic.geojson", label="name", cells="fraction"
).to_table()

means = duckdb.sql("""
    select message_id, shape, sum(value * fraction * cos(radians(latitude))) / sum(fraction * cos(radians(latitude))) as mean
    from points
    where value is not null
    group by message_id, shape
    order by message_id, shape
""").arrow()
```

`with_shapes` and `with_locations` can not be combined on one reader: use one reader for each. Calling `with_shapes` again
replaces the shapes.
