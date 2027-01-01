# Geometry for maps and GIS

`geometry=` on `to_table`, `to_parquet`, `ZarrReader.extract_points` and `extract_shapes` appends a `geometry` column of
points, so map and GIS tools see geometry without any conversion. `to_parquet(geometry=...)` writes GeoParquet.

```python
from gribtoarrow import GribReader

table = GribReader("gfs.grib2").where(variable="2t").to_table(geometry="point")

import lonboard                               # about 1 million points on the GPU, no GeoPandas round trip
lonboard.viz(table)

GribReader("gfs.grib2").to_parquet("gfs_geo/", geometry="wkb")   # GeoParquet: QGIS, DuckDB spatial, GeoPandas, BigQuery
```

| `geometry=` | Column | GeoParquet | Use it for |
|---|---|---|---|
| `"point"` | GeoArrow `geoarrow.point`, `struct<x, y>` | 1.1, native `point` encoding | Arrow tools: lonboard, GeoPandas (`GeoDataFrame.from_arrow`), polars (an extension type). About 1 ms per million points |
| `"wkb"` | GeoArrow `geoarrow.wkb`, 21 bytes a point | 1.0, `WKB` encoding | Files that must open everywhere: GDAL / QGIS and DuckDB read it as geometry. About 50 ms per million points |
| `"polygon"` | GeoArrow `geoarrow.polygon`, `list<list<struct<x, y>>>`, the grid **cell** of each row | 1.1, native `polygon` encoding, `geometry_types: ["Polygon"]` | Drawing the grid itself as a choropleth (lonboard `PolygonLayer`, GeoPandas), cell by cell joins and areas |
| `"polygon_wkb"` | GeoArrow `geoarrow.wkb` of Polygons, 93 bytes a cell | 1.0, `WKB` encoding, `geometry_types: ["Polygon"]` | The same cells in files that must open everywhere (QGIS, DuckDB `ST_Area` / `ST_Intersects`) |

- With locations, `geometry_point=` chooses the point of each row: `"location"` (the default) is the location itself, such
    as the station (`lat` / `lon`); `"grid"` is the grid point its value came from (`nearestlatitude` / `nearestlongitude`).
    That is one point per rank with `neighbours=k`, the nearest one with `interpolate=`, and null where no grid point
    was within `max_distance`. Without locations every row is a grid point (`Latitudes` / `Longitudes`, or `latitude` /
    `longitude` for shapes), so the option has no effect.

    ```python
    reader = GribReader("gfs.grib2").with_locations(stations, neighbours=4)
    reader.to_table(geometry="point")                          # the stations
    reader.to_table(geometry="point", geometry_point="grid")   # the 4 grid points around each station
    ```
- The CRS is OGC:CRS84 (WGS84 longitude, latitude). Longitudes are in [-180, 180) in the geometry, so that 0..360 grids land
    where maps expect them, whatever `longitudes=` says for the coordinate columns (see [Output longitudes](coordinates.md#output-longitudes)).
- A point is null when its latitude or longitude is null.
- With `layout="normalized"` the geometry is written once per grid, in `grid/`.
- **Grid cells** (`geometry="polygon"` / `"polygon_wkb"`): each row keeps its grid point and value, and the geometry is
    the polygon of its cell instead of the point. The cells are the bounds `with_shapes(cells="touched")` uses: the
    midpoints between neighbouring points, outer edges mirrored, latitudes clamped to +-90, so a global 0.25 degree grid
    tiles the sphere exactly. On a regular grid they are rectangles in longitude / latitude; on a projected grid (Lambert,
    polar stereographic) they are the skewed quadrilaterals through the mean of the 4 surrounding points, so cells that
    share an edge share the vertices of it. Rings are counter clockwise, 5 vertices, in OGC:CRS84.

    ```python
    cells = GribReader("era5.grib").where(variable="2t").to_table(geometry="polygon")
    lonboard.viz(cells)                               # or geopandas.GeoDataFrame.from_arrow(cells)
    GribReader("hrrr.grib2").to_parquet("hrrr_cells/", geometry="polygon_wkb")   # GeoParquet of cells
    ```

    Restrictions: the grid needs a 2-D layout (`Ni` x `Nj`), the same as `cells="touched"`, so reduced Gaussian and
    unstructured grids raise `ValueError`; and it can not be combined with `with_locations` / `with_shapes` (those rows are
    not the whole grid) or used on `ZarrReader`. Longitudes are wrapped as for points, each cell moving with its centre: a
    cell on the antimeridian reaches past +-180 (for example -180.125 to -179.875) instead of being split, which keeps the
    cells gap free and their areas right. Projection libraries wrap longitudes, so reproject those cells (the column of cells at +-180) with care: GeoPandas `to_crs` turns a cell reaching past -180 into one spanning the globe, so drop them first (`cells[(cells.bounds.minx >= -180) & (cells.bounds.maxx <= 180)]`). A cell that contains a geographic pole of a rotated grid is degenerate in
    longitude / latitude. The polygons are built once per grid and shared by its messages; for a table of your own use
    `gribtoarrow.geometry.add_cell_polygons(table, (nj, ni), "polygon")`. About 0.5 s per million cells.
- Only pyarrow is needed. The GeoArrow types travel as Arrow field metadata, and the GeoParquet `geo` entry is in the
    schema metadata of the table, so `pyarrow.parquet.write_table(table, ...)` writes GeoParquet too.
- For a table of your own, such as the result of `get_data()`, use `gribtoarrow.geometry.add_geometry(table, "point")`.

Checked with GeoPandas 1.2, lonboard 0.17, DuckDB 2.0 and GDAL 3.12: all read the `"wkb"` files and tables. GeoPandas and
lonboard also read `"point"`. DuckDB and GDAL 3.12 see the `"point"` encoding only as a struct of `x` and `y`, which is
also what they do with the same encoding written by GeoPandas.
