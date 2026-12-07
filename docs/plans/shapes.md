# Selecting grid points inside shapes (GeoJSON, shapefiles): plan and implementation spec

Status: plan (2026-12-07). Request: "plan how shape files can be used, this might be shape file or json. Ideally
multiple shapes could be specified, perhaps these can be named / labelled in the result set."

polarsgeotools has nothing similar (only nearest point and timezone helpers), so this is new work. It reuses the
location machinery, because a set of shapes resolves, once per grid, to a list of (shape, grid point) pairs. That is
the same shape of data as the nearest-point lookups behind `with_locations`.

Facts checked on PyPI on 2026-12-07:

| Package | Version | Licence | Wheel | Role here |
|---|---|---|---|---|
| pyshp | 3.1.11 | MIT | 0.08 MB, pure Python, py>=3.10 | **optional extra** `gribtoarrow[shapes]`; reads .shp/.dbf, including zipped |
| shapely | 2.2.0 | BSD-3 | 1.6–3.4 MB | used only if installed (WKT/WKB input); **dev** dependency for the cross-check |
| pyproj | 3.8.0 | MIT | 5–11.7 MB | used only if installed (projected .prj / CRS) |
| pyogrio | 0.13.0 | MIT | 24–34 MB (bundles GDAL) | **not used**: too large for a reader of two formats |
| regionmask | 0.13.0 | MIT | 0.07 MB (+ shapely, geopandas …) | benchmark baseline only |

GeoJSON (RFC 7946) rules that matter here:
- Coordinates are WGS84 lon/lat.
- A line between two positions is a straight line in lon/lat (§3.1.1). That is planar, not a great circle, and it is
  what shapely and regionmask do too.
- Exterior rings should be counterclockwise. Parsers should not reject other windings, so we ignore winding.
- Objects crossing the antimeridian should be split (§3.1.9), but files in the wild often aren't.

Natural Earth (used for benchmarks only) is public domain.

## 1. Decisions

| Topic | Decision |
|---|---|
| Entry point | New `with_shapes(...)` on `GribReader` and `ZarrReader` (in `_BaseReader`), parallel to `with_locations`. There is no `with_area` today; a bounding box is just a rectangle shape. |
| Inputs, no extra dependency | GeoJSON file, text or dict: Geometry, Feature or FeatureCollection. `{label: geometry}` dicts. Lists of geometries or features. Any object with `__geo_interface__` (shapely, GeoPandas GeoDataFrame or GeoSeries, pyshp shapes). |
| Shapefile | `.shp` or `.zip` path, read with pyshp (extra `gribtoarrow[shapes] = ["pyshp>=2.3"]`). The core wheel and its required dependencies are unchanged. |
| WKT / WKB | Accepted only when shapely is importable (`shapely.from_wkt` / `from_wkb` → `__geo_interface__`). Otherwise there is a clear ImportError. |
| Geometry types | Polygon and MultiPolygon only. Anything else raises ValueError naming the shape. |
| CRS | Assume WGS84 lon/lat. A geographic .prj (GEOGCS, any datum) is accepted as is. A projected .prj, a GeoJSON legacy `crs` that is not CRS84/EPSG:4326, or a GeoDataFrame with a projected `.crs` is reprojected with pyproj if installed (GeoDataFrame: `to_crs(4326)`). Otherwise ValueError. |
| What is "inside" | The **grid point** (the cell centre) is in the polygon. This is the regionmask/rasterio default (`all_touched=False`). Edges are straight in lon/lat. Even-odd rule per polygon part (holes work, winding is ignored), and the union of the parts of a MultiPolygon. Overridable with `cells=` (§2a); `"centre"` is the default (user decision 2026-12-07) and must be documented as such in docstrings and README. |
| Boundary | A half-open crossing rule. A point exactly on an edge shared by two adjacent shapes belongs to exactly one of them, so country tilings never double count. |
| Overlapping shapes | One row per (grid point, shape). A point inside 3 shapes gives 3 rows. |
| Labels | The `shape` column, `dictionary<int32, utf8>`, plus `shape_id` (uint32, position of the shape in the input). |
| Shapes with no point inside (small islands) | `if_empty="nearest"` (**default**, user decision 2026-12-07) gives them the single grid point nearest their representative point, so every shape appears in the result. `if_empty="skip"` drops them. |
| Aggregation | **Not built in** for v1. Output is long format with grid lat/lon, so area-weighted means are one polars or duckdb group_by. The README gives the recipe. Revisit if users ask. |
| Combining | Works with `where`, `with_conversions`, `to_table`, `to_parquet`, `map`. **Mutually exclusive with `with_locations`**: setting one when the other is set raises. Calling `with_shapes` again replaces the shapes. |
| Zarr | Point indexes go to the existing partial-read planner, so only chunks/blocks touching a shape are fetched. Add `ZarrReader.extract_shapes` (batched across fields, like `extract_points`). |

## 2. API (exact)

```python
def with_shapes(
    self,
    shapes: ShapesLike,
    label: str | Sequence[str] | None = None,
    properties: Sequence[str] | bool = False,
    if_empty: Literal["nearest", "skip"] = "nearest",
    cells: Literal["centre", "touched", "fraction"] = "centre",
) -> Self: ...

# Zarr only, batched like extract_points (same rows / order / schema as
# with_shapes(...).where(**selection).to_table()):
def extract_shapes(self, shapes, variables=None, label=None, properties=False, if_empty="nearest", **selection) -> pa.Table: ...

# Per field / message (like get_data_with_locations):
GribMessage.get_data_in_shapes() -> pa.Table
ZarrField.get_data_in_shapes() -> pa.Table

# Standalone, for users and tests:
gribtoarrow.shapes.read(shapes, label=None, properties=False) -> ShapeSet
gribtoarrow.shapes.contains(shape_set, lats, lons) -> pa.Table   # columns shape_id (uint32), point_index (int64)
```

`ShapesLike` resolution, in this order. The first match wins:
1. `str` / `os.PathLike` naming an existing file:
   - suffix `.geojson` / `.json` → GeoJSON;
   - `.shp` → shapefile;
   - `.zip` → shapefile in the zip. Several .shp in the zip raise ValueError listing them; select one with `"x.zip/inner.shp"`, which pyshp supports;
   - other suffixes raise `ValueError("Unknown shapes file type '<suffix>': use .geojson, .json, .shp or .zip")`.
2. `str` whose stripped text starts with `{` → GeoJSON text. Starts with `POLYGON`/`MULTIPOLYGON` (case-insensitive) → WKT.
   Any other str → `FileNotFoundError(path)`.
3. `bytes` / `bytearray` / `memoryview` → WKB.
4. A `dict` with `"type"` in `{"Polygon","MultiPolygon","Feature","FeatureCollection"}` → GeoJSON. Any other `"type"` →
   ValueError (see the errors below). A dict without `"type"` is a mapping `{label: geometry}`. Each value is resolved by
   rules 2–5 and must be one geometry. The keys become the labels; a `label=` argument with a dict raises
   `ValueError("label can not be given with a {label: shape} mapping")`.
5. An object with `__geo_interface__` → that mapping, then rule 4. A GeoDataFrame gives a FeatureCollection with
   properties.
6. A `list` / `tuple` → each item resolved by 2–5. A FeatureCollection item contributes all its features.

Labels (column `shape`):
- `label` is a str → the property of that name of each feature, converted with `str()`.
  A missing or null value raises `KeyError("Shape <i> has no property '<label>'")`.
- `label` is a sequence → one label per resolved shape.
  A length mismatch raises `ValueError("label has <n> names for <m> shapes")`.
- `label` is None:
  - the mapping key (rule 4);
  - else the feature's `"id"` if **every** feature has one;
  - else `str(shape_id)`.
- Labels need not be unique: `shape_id` is.

`properties`: False → none. True → every property key seen in any feature, in first-seen order. A sequence → those keys;
a key missing in a feature gives null. Column types come from `pa.array(values)`; if that fails, cast with
`str()` → utf8. Property names that collide with output columns raise `ValueError("Property '<name>' clashes with an output column")`.

### Output schema

`get_data_in_shapes()`:

| column | type | notes |
|---|---|---|
| shape_id | uint32 | position of the shape in the resolved input |
| shape | dictionary<int32, utf8> | the label |
| … properties | as inferred | only when `properties` is set |
| parameterId | int32 | as get_data_with_locations (null for Zarr) |
| modelNo | uint8 | idem |
| forecast_date | timestamp[us] | idem |
| datetime | timestamp[us] | idem |
| latitude | float64 | the grid point |
| longitude | float64 | the grid point, as stored (GRIB: as the iterator gives it) |
| value | float64 | null where missing; conversions applied |

- **Row order:** by `shape_id`, then grid point order (GRIB: iterator order; Zarr: C order of the spatial dimensions).
- **`to_table` / `to_parquet`:** prepend the identity columns (`message_id`, `shortName`, …) exactly as with locations.
- **Empty output:** a field with no point in any shape gives 0 rows with the full schema.

### Errors (exact text)

- `ValueError("Shape <i> is a <Type>: only Polygon and MultiPolygon shapes are supported")`
- `ValueError("Shape <i> has a ring with fewer than 4 positions")` — first == last is required, as in RFC 7946; rings that aren't closed are closed silently.
- `ValueError("Shape <i> has a non finite coordinate")`
- `ImportError("Reading shapefiles needs pyshp: pip install 'gribtoarrow[shapes]'")`
- `ImportError("WKT / WKB shapes need shapely: pip install shapely")`
- `ValueError("The shapes in '<src>' are in a projected coordinate system (<name>): install pyproj (pip install pyproj) to reproject them, or reproject them to WGS84 (EPSG:4326) first")`
- `ValueError("with_shapes and with_locations can not be used together on one reader: use one reader for each")`. Raised by whichever is called second.
- `ValueError("if_empty must be 'nearest' or 'skip'")`
- `ValueError("No shapes given")` (empty input)

## 2a. `cells=`: which grid cells count as inside (user decision 2026-12-07)

| Value | Rule | Extra column | Comparable to |
|---|---|---|---|
| `"centre"` (**default**) | the grid point (cell centre) is inside (§3). Shared borders: exactly one shape | none | regionmask default, rasterio/GDAL `all_touched=False` |
| `"touched"` | the cell polygon and the shape intersect with positive area (cells merely sharing a corner/edge with the shape outline do not count). A cell on a border belongs to every shape it overlaps | none | rasterio/GDAL `all_touched=True` |
| `"fraction"` | as `"touched"`, plus the exact fraction of the cell area inside the shape | `fraction: float32` in (0, 1], placed after `shape` | exactextract, xagg, xESMF SpatialAverager; regionmask `mask_3D_frac_approx` (approximate) |

- **Cell bounds** (needed only for touched/fraction), computed once per grid and cached with the membership:
  - **Regular lat/lon and reduced/regular Gaussian:** edges are midway between neighbouring points along each axis, and the outer edges mirror the inner spacing. Latitudes are clamped to [-90, 90]. Global longitude wraps, so the first cell's west edge is the midpoint with the last point.
  - **Other grids (Lambert, polar stereographic, curvilinear Zarr):** corners are the mean of the 4 surrounding centres, with edge corners extrapolated (the cf_xarray / xESMF method). Cells are quadrilaterals in lon/lat.
  - Unstructured grids, and GRIB grid types without a 2-D (Ni, Nj) layout, raise `ValueError("cells='touched'/'fraction' needs a structured grid; use cells='centre'")`.
- **Fraction:**
  - Clip the cell polygon against each part of the shape with Sutherland–Hodgman against the shape's edges, or Greiner–Hormann for non-convex shapes; implementer's choice, but it must be exact to 1e-9 vs shapely.
  - Area in lon/lat (planar). This is consistent with straight edges in lon/lat (§3). The cos(lat) area weight is the user's step, as in the README recipe.
  - Holes are subtracted. Antimeridian and poles follow §3: clip in the normalised (unwrapped) frame, using the same ±360 candidates as the point test.
- **Fast path:**
  - A cell whose 4 corners are all strictly inside one part and which crosses no edge (bbox test against edge buckets) has fraction 1 with no clipping.
  - A cell whose bbox misses the shape bbox is skipped.
  - Only cells crossing the outline are clipped.
- **Interactions:**
  - `if_empty="nearest"` applies under every mode. With touched/fraction it only triggers for shapes smaller than any cell overlap, i.e. none. The nearest row gets `fraction` = clipped fraction, or 1.0 if zero.
  - `fraction` column type and position are part of the schema only when `cells="fraction"`.
  - Errors:
    - `ValueError("cells must be 'centre', 'touched' or 'fraction'")`
    - the structured-grid error above.
- **Docs (S6):**
  - The README states the default (`centre`) and the three modes, with the table above.
  - The recipe gives an area-weighted mean with fraction: `sum(v*f*cos(lat))/sum(f*cos(lat))`.
  - Note that under `touched`/`fraction` border cells appear in several shapes.
- **Tests (S3b):**
  - Fractions vs `shapely.intersection(cell, shape).area / cell.area` (abs 1e-9).
  - The sum over a tiling of shapes is 1 per covered cell.
  - `touched` == (fraction > 0).
  - `centre` ⊆ `touched`.
  - Antimeridian/polar fixtures.
  - Lambert-grid bounds sanity (cells tile without gaps: summed planar area equals the hull area within 1e-6).

## 3. Geometry rules (exact)

The `ShapeSet` layout follows GeoArrow's native MultiPolygon layout, with float64 arrays:
- `x` (lon), `y` (lat);
- `ring_offsets` (int64, rings → coordinates);
- `part_offsets` (polygons → rings, exterior first);
- `shape_offsets` (shapes → polygons);
- per shape `bbox` (minx, miny, maxx, maxy, after the steps below).

Normalisation, done in Python at read time, per ring:
1. Drop the closing duplicate (keep the ring implicit-closed). Drop consecutive duplicates.
2. **Antimeridian unwrap.** For each edge with |Δlon| > 180, unless both ends have |lat| == 90 (a pole-closure edge,
   e.g. Natural Earth Antarctica), shift that vertex and every later vertex by −360·sign(Δlon). The ring then has
   continuous longitudes and may extend past ±180.
3. **Polar rings.** If, after unwrapping, |last_lon − first_lon| > 180, the ring encircles a pole. Close it via the pole:
   - Pick the pole: +90 if the mean vertex latitude > 0, −90 if < 0. If it is exactly 0, raise
     `ValueError("Shape <i> has a ring around a pole on the equator")`.
   - Append (last_lon, pole) and then (first_lon, pole). The edge between them is horizontal at the pole and never counts.
     The ring then closes with a vertical edge to the first vertex and spans 360° of longitude.
4. The bbox of the shape is the min/max over all its parts after the above.

Point test for grid point (lat, lon), done in C++:
- `py = clamp(lat, -90 + 1e-9, 90 - 1e-9)`, so polygons reaching a pole include the pole row.
- `px0 = ((lon + 180) mod 360) − 180`, in [−180, 180).
- Test `px` in {px0, px0 + 360, px0 − 360} that lie within [bbox.minx, bbox.maxx]. The point is in the shape if any
  candidate is in any part. Stop at the first hit, so it is never counted twice for one shape.
- Part test, even-odd over all rings of the part. Edge (x1,y1)→(x2,y2) counts iff `(y1 > py) != (y2 > py)` and
  `px < x1 + (py − y1) * (x2 − x1) / (y2 − y1)`. Use this exact expression, in this operand order, everywhere: the
  C++ banded path, the scanline path (§4) and the Python reference (`gribtoarrow/shapes.py::_reference_contains`).
  They must agree bit for bit.

Consequences to document:
- A point exactly on a shared edge falls in exactly one of the two shapes.
- A grid point at ±180 belongs to the shape east of the antimeridian. Natural Earth Fiji/Russia are split there.
- Rings that self-intersect follow even-odd; there is no validation.

`if_empty="nearest"`:
- The representative point of a shape is the vertex mean of the exterior ring of its part with the largest bbox area.
  Normalise its lon with the same mod-360 rule.
- That point gets its nearest grid point with the existing nearest-point code, including the in-domain test: GRIB in C++
  (`findNearestWithKdTree` or the bounding-box rule, as for locations), Zarr via `_zarr_locations.find_nearest`. If it is
  outside the grid, the shape stays empty. These rows are inserted so the order by shape_id is kept.

## 4. Implementation

**C++, `src/polygons.hpp` (header only, like `nearestindex.hpp`):**
- `class PolygonSet` is built from the arrays above. Per shape it holds a latitude-band edge index:
  - `B = min(1024, max(1, edges / 8))` equal bands over [bbox.miny, bbox.maxy];
  - each edge is registered in every band its y-range overlaps;
  - a point tests only its band's edges.
- `void contains(const double* lats, const double* lons, size_t n, std::vector<uint32_t>& shape_ids, std::vector<int64_t>& point_index) const`:
  - loops shapes in order, then points in order (so the output is sorted by shape, then point);
  - uses a bbox prefilter per shape.
- Fast path `containsRegular(const double* lat_axis, size_t nlat, const double* lon_axis, size_t nlon, bool lat_major, …)`:
  - for each latitude row inside the shape bbox, compute the crossing x of the band edges with the same expression;
  - sort them;
  - each column's inside/outside is then the parity of crossings with `px < x_int`. This is identical to the point test.
  - Use it when the grid is a product of 1-D axes.
- Bindings in `module.cpp`: `_core.PolygonSet(x, y, ring_offsets, part_offsets, shape_offsets)`, which takes pyarrow arrays and copies them.
  - Methods: `contains(lats, lons) -> ArrowData` and `contains_regular(lat_axis, lon_axis, lat_major) -> ArrowData`.
  - Both return columns `shape_id` (uint32) and `point_index` (int64), with the GIL released. Update `_core.pyi`.

**GRIB (`src/gribreader.*`, `src/gribmessage.*`):**
- `GribReader::setShapes(std::shared_ptr<const PolygonSet>)` clears the location cache, like `setLocations`.
  `setLocations` and `setShapes` each clear the other.
- In `getLocationData`, when shapes are set, build a `GribLocationData` instead of the nearest lookup:
  - `rows` = shape_id as int64;
  - `indexes` = the **values** index of each member: `perm.empty() ? k : perm[k]` for iterator position `k`;
  - `nearestLatitude/Longitude` = geometry lat/lon at `k`;
  - `distance` = empty (not exported).
- Use the cached `GridGeometry` (`getOrBuildGeometry`) for lat/lon. Use `containsRegular` when `gridType == "regular_ll"`
  and the geometry is a lat × lon product (check: Ni equal longitudes repeated per row). Otherwise use `contains`.
- `getLocationValues()` then works unchanged; `codes_get_double_elements` / full decode is chosen as today.
- `if_empty="nearest"` is passed to `setShapes` as a bool. After the membership build, each empty shape gets its nearest
  point as in §3 (the reader's nearest-point code on its representative point, passed from Python with the PolygonSet).
- The cache key stays `GridArea`. The entry id changes with every `setShapes`, so the Python passthrough cache keyed by id
  stays valid.

**Python (`gribtoarrow/shapes.py`, new, public, no C++ needed for parsing):**
- `read()` implements §2 and §3 and returns `ShapeSet(labels: list[str], properties: pa.Table, x, y, ring_offsets, part_offsets, shape_offsets, bbox: pa.Table)`.
- `_reference_contains(shape_set, lats, lons)` is pure Python, for tests only.
- `contains()` wraps `_core.PolygonSet`. Cache the built `PolygonSet` on the ShapeSet.

**Readers (`_reader.py`, `_zarr.py`):**
- `_BaseReader.with_shapes` stores `self._shapes` (ShapeSet + passthrough table `shape_id`, `shape`, properties)
  and calls the new hook `_apply_shapes(shape_set)`. The mutual-exclusion check lives in `with_shapes` and `with_locations`.
- `_field_table(field, with_locations)`: `with_locations` becomes "spatial selection active". Call
  `get_data_in_shapes()` when shapes are set, else `get_data_with_locations()`.
- `GribMessage.get_data_in_shapes()`:
  - same code as `get_data_with_locations()`, but the passthrough comes from the shapes table;
  - emit `latitude`/`longitude` from `nearestlatitude/nearestlongitude`;
  - drop `distance`.
  - Factor out the shared builder `_located_table(...)` rather than copying it.
- Zarr: `_located(var)` gains a shapes branch.
  - Build `Hits(rows=shape_id, index=point_index, distance=null array, nearest_latitude=grid.lat.take(index), nearest_longitude=grid.lon.take(index))`,
    cached per `grid_id` (radius irrelevant).
  - Use `contains_regular` when `grid.axes` is not None, else `contains` on the flat grid lat/lon.
  - `ZarrField.get_data_in_shapes()` gathers with `_gather(hits.index)`, which uses the existing planner, so blocks outside all shapes are never fetched.
  - `extract_shapes` is `extract_points` with `with_shapes` (share a private `_extract(...)`).
- `location_cache_info()` also counts shape builds.

**Memory bounds:**
- No dense point × shape mask is ever built.
- A cached entry is about 28 bytes per (point, shape) membership: index, shape id, lat, lon. ERA5 0.25° (1.04 M
  points) × the Natural Earth 110m countries is about 0.3 M memberships, about 8 MB.
- Band index ≤ about 9 × edges entries. Natural Earth 10m countries (about 550 k vertices) is about 5 M ints.
- Guard: if the memberships of one grid exceed 2^31 − 1, raise
  `ValueError("The shapes select more than 2^31 grid points on one grid: use fewer or smaller shapes")`.

## 5. Tests and fixtures

- **`tests/data/shapes/make_shapes.py`** (committed) writes the fixtures. They are small; commit them.
  - `basic.geojson`, a FeatureCollection with:
    - `A`: a square;
    - `B`: a square overlapping A;
    - `H`: a square with a square hole;
    - `M`: a MultiPolygon of 2 squares.
  - `antimeridian_unsplit.geojson`: one polygon from 170 to −170, crossing.
  - `antimeridian_split.geojson`: the same as a MultiPolygon split at 180.
  - `polar.geojson`: a ring around the North Pole at 80° N, not closed via the pole.
  - `natural_earth_style_antarctica.geojson`: has the −90 edge.
  - `basic.shp/.shx/.dbf/.prj` (WGS84 GEOGCS), and `basic.zip` containing the same.
  - `projected.zip`: EPSG:3857 .prj, coordinates in metres.
  - Add `tests/data/shapes/**` to `sdist.include`.
- **`tests/test_shapes.py`:**
  - **Parsing:** every input form of §2 gives the same ShapeSet as `basic.geojson`. This covers path, text, dict, Feature, list, mapping, `__geo_interface__` (shapely, if installed), WKT/WKB (skip without shapely) and shapefile/zip (skip without pyshp).
  - **Labels:** the default (id, then position) and `properties` inference.
  - **Errors:** every message in §2.
  - **CRS:** a projected .prj raises without pyproj. With pyproj (skip if missing), the result matches the WGS84 fixture to 1e-6°.
  - **Geometry:**
    - C++ `contains` == `contains_regular` == `_reference_contains`, bit identical, on a 0.25° global grid plus 10 k random points. Include points exactly on edges and vertices, lat ±90, and lon −180/180/0/360.
    - Against `shapely.contains_xy` (dev dependency): identical for points farther than 1e-9° from any edge.
    - Holes, overlap (rows in both A and B), multipolygon union.
    - Unsplit == split antimeridian polygon.
    - The polar ring includes the 90° N row.
    - The Antarctica style includes the −90 row.
    - A shared edge belongs to exactly one of two adjacent squares.
  - **Readers:**
    - GRIB `gep01.t00z.pgrb2a.0p50.f003` and the Zarr `era5_like_v2`, `wb2_like_lonlat_v2`, `sharded_v3`, `curvilinear_v2` stores:
      - the schema is identical across formats;
      - members == `_reference_contains` on the reader's own grid;
      - values == `get_data()` values at those points.
    - GRIB and Zarr agree on a regular global grid (as in `test_grib_and_zarr_agree_on_a_regular_global_grid`).
    - `if_empty` behaviour; the mutual exclusion with `with_locations`; `to_table` / `to_parquet` columns.
    - `extract_shapes` == `with_shapes(...).to_table()`.
    - Zarr partial reads: a small shape on a multi-chunk fixture fetches only the chunks it touches, checked via store `stats`.
    - The cache is built once per grid.
- `pyshp` and `shapely` go in the dev group. `pyproj` doesn't: those tests skip without it.

## 6. Benchmarks

- New scenarios in `benchmarks/zarr/zbench_common.py`, `kind="shapes"`:
  - `e_countries`: ERA5 `2m_temperature`, 24 h, all Natural Earth 110m admin-0 countries, giving long rows → Parquet.
  - `e_small`: the same with 3 countries (Netherlands, Belgium, Luxembourg), to show partial reads.
- The shapes file is downloaded by the bench script into the bench data dir and not committed. Record its version.
- Tools:
  - gribtoarrow `extract_shapes`;
  - xarray + regionmask 0.13 (`mask_3D` on the grid, then `where`/stack to the same long rows; give xarray a bbox `.sel` first for `e_small`, to be fair);
  - optionally rioxarray clip.
- GRIB side: the GFS 0.25° file from `benchmarks/run.py` with the same two shape sets, vs xarray+cfgrib+regionmask.
- Report: wall time, peak RSS, requests and bytes (Zarr); medians of 3, using `ab.py`-style interleaving for any later change.
- Verify: membership vs regionmask. Report the count of differing points; all should be within 1e-6° of a boundary.
  Values are bit identical where membership agrees.

## 7. Tasks

| ID | Model | Task | Files | Acceptance | Depends on |
|---|---|---|---|---|---|
| S1 | Haiku | Fixtures and generator script, `sdist.include`, dev dependencies (pyshp, shapely), extra `shapes = ["pyshp>=2.3"]` | `tests/data/shapes/**`, `pyproject.toml`, `uv.lock` | fixtures as in §5; `uv sync` works | – |
| S2 | Sonnet | `gribtoarrow/shapes.py`: parsing (§2), normalisation (§3), labels/properties, errors, CRS, `_reference_contains` | `gribtoarrow/shapes.py`, `__init__.py` (export `shapes`) | parsing / label / error / CRS tests of §5 pass; ty + ruff clean | S1 |
| S3 | Sonnet | C++ `PolygonSet` (banded + regular scanline), bindings, `_core.pyi`, `shapes.contains` | `src/polygons.hpp`, `src/module.cpp`, `CMakeLists.txt`, `gribtoarrow/_core.pyi` | bit identical to `_reference_contains` and between the two paths; shapely cross-check; GIL released | S2 (reference) |
| S3b | Sonnet | Cell bounds per grid type (cached), `touched` and exact `fraction` membership (§2a) in C++, bindings, `shapes.contains(..., cells=)` | `src/polygons.hpp`, new `src/cellbounds.hpp`, `src/module.cpp`, `_core.pyi`, `gribtoarrow/shapes.py`, tests | §2a tests | S3 |
| S4 | Sonnet | GRIB integration (passes `cells`, adds `fraction` column): `setShapes`, `GribLocationData` build, `if_empty`, `get_data_in_shapes`, `_BaseReader.with_shapes`, mutual exclusion, shared `_located_table` | `src/gribreader.*`, `src/gribmessage.*`, `gribtoarrow/_reader.py`, `_api.py` (protocol) | GRIB reader tests of §5; existing suite unchanged | S3, **G2 merged** |
| S5 | Sonnet | Zarr integration (passes `cells`): shapes branch of `_located`, `get_data_in_shapes`, `extract_shapes`, cache info | `gribtoarrow/_zarr.py`, `_zarr_locations.py` | Zarr and GRIB vs Zarr tests of §5, including the partial-read assertion | S4 |
| S6 | Haiku | README "Selecting regions with shapes" (inputs, labels, schema, boundary rule, polars/duckdb area-weighted mean recipe), "What changed" entry, docstrings | `README.md` | examples run on the fixtures | S5 |
| S7 | Sonnet | Benchmarks §6 and a `RESULTS.md` section | `benchmarks/**` | numbers and verify counts recorded | S5 |

- **Order:** S1 → S2 → S3 can start now; they only touch new files. S4 and S5 touch the same code as polarsgeotools G1/G2
  (`GribLocationData`, `getLocationData`, `with_locations`, `_zarr.py::_located`, the Zarr planner inputs), so start them
  **after G2 is merged**.
- **G4 (`local_time=True`)** should also accept shapes later: the timezone is per grid point, a larger lookup. That is out of scope here and noted in G4.
- **Rules for implementers:**
  - Commit with explicit paths, never `git add -A`.
  - Don't push.
  - End commits with the attribution line given by the harness.
