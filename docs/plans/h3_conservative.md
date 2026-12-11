# Conservative (area-weighted) remapping from grid cells to H3 cells (#44)

Strategy C, alongside point binning (A, `h3_resolution=`) and hexagon sampling (B, `with_h3`). Each hexagon gets the
overlap-area-weighted mean of the grid cells that intersect it, so totals are conserved:

    value(hex)    = Σ_i v_i · w(i, hex) / Σ_i w(i, hex)      over the cells i with a valid value
    coverage(hex) = Σ_i w(i, hex) / area(hex)                 over the same cells
    w(i, hex)     = area(cell_i ∩ hex) on the sphere, km²

Conservation identity (what the tests check): Σ_hex value·coverage·area(hex) = Σ_i v_i · area(cell_i), over valid i.

## 1. Public API

### 1a. `to_table` / `to_parquet` / CLI

```python
reader.to_table(h3_resolution=5, h3_method="conservative")
reader.to_parquet(path, h3_resolution=5, h3_method="conservative")
gribtoarrow convert FILE OUT --h3-resolution 5 --h3-method conservative
```

- `h3_method: Literal["point", "conservative"] = "point"`. `"point"` is today's behaviour (strategy A), unchanged.
- `"conservative"` needs `h3_resolution` (an int, or `"auto"`, which uses the same `suggest_h3_resolution(method="bin")`
  as point binning). Without it: `ValueError("h3_method='conservative' needs h3_resolution")`. An unknown method is a
  ValueError too.
- The result has **one row per hexagon per message** instead of one row per grid point:
  - the identifying columns of the message, the same ones and in the same order as `to_table` puts first today
    (`message_id`, `shortName`, `parameterId`, `step`, `level`, `typeOfLevel`, `datetime`, plus whatever else
    `_field_table` adds), repeated on every row of that message;
  - the hexagon's centre, under the legacy whole-grid point names (`Latitudes`, `Longitudes`), so `_names.apply`
    renames it like any other table (`latitude` / `longitude` with `names="v1"`), and `longitudes=` applies;
  - the value under the legacy value name (`Values`, i.e. `value` in v1): float64, null when no valid cell overlaps
    the hexagon;
  - `coverage`: float64 in [0, 1], the valid overlap area divided by the exact area of the hexagon
    (`cellAreaKm2`). Below 1 at the edge of a regional grid and where cells are missing;
  - `h3`: uint64, last (as with point binning).
  Rows are sorted by `h3` within a message. Only hexagons that overlap at least one cell are emitted (a hexagon whose
  overlapping cells are all missing is emitted with a null value and coverage 0).
- Not allowed together (ValueError, with a message saying why): `with_locations` / `with_shapes` / `with_h3` set on
  the reader, `with_locations=True`, any `geometry=`, `layout="normalized"` in `to_parquet`.
- Grids without a 2-D layout (`_layout(...)` returns None: reduced Gaussian, unstructured) raise
  `ValueError("h3_method='conservative' needs a structured grid ...")`, worded like the cell polygon error in
  `geometry._cell_rings`.
- Both `GribReader` and `ZarrReader` support it (both have `_h3_grid()` and a `grid_id`). `TableReader` (in progress
  on another branch) is out of scope: do not touch `gribtoarrow/_table.py`.

### 1b. `gribtoarrow.h3` module functions (add to `__all__` and the module docstring's list of strategies)

- `conservative_weights(field, resolution) -> pa.Table`: columns `h3` (uint64), `point_index` (int64, the row of
  `field.get_data()`), `overlap_km2` (float64). Sorted by `h3`, then `point_index`. For users who want to apply the
  weights themselves (e.g. in DuckDB). `field` is a `GribMessage` or `ZarrField`.
- `remap_conservative(field, resolution) -> pa.Table`: the per-message table of 1a without the identifying columns
  (`h3`, `latitude`, `longitude`, `value`, `coverage`, v1 names). Uses the same cache as the readers when the field
  has a reader.
- `cell_area_km2(cells) -> pa.Array`: the exact area of each H3 cell (float64, null for null / invalid).
- `pentagons(resolution) -> pa.Array`: the 12 pentagon cells of a resolution (uint64). Needed by the tests, and
  useful in its own right.

## 2. C++: `src/h3remap.cpp` (new)

Compile it like `src/h3bind.cpp` in CMakeLists.txt: add it to the extension sources and to the
`set_source_files_properties(... INCLUDE_DIRECTORIES third_party/h3/include COMPILE_DEFINITIONS H3_PREFIX=gta_h3_)`
list. Declare `void bind_h3remap(nanobind::module_& m);` in `src/module.cpp` and call it next to `bind_h3(m)`.
Reuse `importDoubles` / `ArrowData` / `Validity`-style helpers from `arrowdata.hpp` / `arrowimport.hpp` (`Validity`
and `rawBytes` are in an anonymous namespace in `h3bind.cpp`: copy them or move them into a small shared header).

### 2a. `H3Weights`: a nanobind class

```
_core.h3_conservative_weights(lats, lons, nj, ni, resolution, threads=0) -> H3Weights
H3Weights.num_points, .num_hexagons, .num_weights, .nbytes
H3Weights.to_arrow() -> ArrowData        # h3 (uint64), point_index (int64), overlap_km2 (double)
H3Weights.apply(values) -> ArrowData     # h3, latitude, longitude, value, coverage (one row per hexagon)
_core.h3_cell_area_km2(cells) -> ArrowData   # column area_km2
_core.h3_pentagons(resolution) -> ArrowData  # column h3
```

Storage, CSR by hexagon: `hexes` (uint64, sorted), `hexArea` (double, `gta_h3_cellAreaKm2`), `hexLat` / `hexLon`
(centres, degrees), `offsets` (size num_hexagons + 1), `point` (uint32: grids stay below 2^32 points; check and throw
if not), `overlap` (double). About 12 bytes a weight. Release the GIL in the build and in `apply`.

### 2b. Cell polygons

Use `cellbounds::curvilinearCorners(lats, lons, nj, ni, cornerLat, cornerLon)`, which is what `geometry="polygon"`
already uses, so the conservative cells and the published cell polygons are identical. Cell k = (j, i) has corners
(j, i), (j, i+1), (j+1, i+1), (j+1, i) of the (nj+1) × (ni+1) mesh (see `geometry._cell_rings`). Clamp latitudes to
±90. Corner longitudes are continuous and may leave [-180, 180]: harmless, because the projection below uses
sin / cos of longitude differences.

Densify each cell edge by **linear interpolation in lat/lon** (a regular grid's cell edges are a meridian and a
parallel, and a parallel is not a great circle): m = ceil(max(|Δlat|, |Δlon|) / 0.25°) segments, 1 ≤ m ≤ 64.

### 2c. Hexagon polygons

`gta_h3_cellToBoundary` (up to 10 vertices, pentagons and distortion vertices included). Densify each edge along the
great circle (slerp) to segments of at most 0.25°. Cache the densified boundary per hexagon during the build.

### 2d. Candidate hexagons of a cell

- Cell no larger than the average hexagon (`cellArea <= getHexagonAreaAvgKm2(res)`): seeds = `latLngToCell` of the
  centre and of the 4 corners; candidates = the union of `gridDisk(seed, 1)` over the seeds (pentagons give fewer
  neighbours: fine), deduplicated.
- Larger cell: `polygonToCellsExperimental` with `CONTAINMENT_OVERLAPPING` (flag 2) on the densified cell polygon,
  as `h3_polygon_to_cells` does.
- Then intersect with each candidate (2e) and drop overlaps below 1e-12 × the cell area.
- Correctness check, in a debug assertion and in the tests: Σ_hex overlap(i, hex) = area(cell_i) to within 1e-9
  relative. If a candidate search misses a hexagon this check fails, so make it a test, not only an assertion.

### 2e. Intersection on the sphere

Per cell, use a **Lambert azimuthal equal-area projection centred on the cell centre** (sphere,
R = 6371.0088 km, the radius `h3.py` already uses as `_EARTH_RADIUS_KM`):

    k = sqrt(2 / (1 + sin φ0 sin φ + cos φ0 cos φ cos(λ − λ0)))
    x = R k cos φ sin(λ − λ0)
    y = R k (cos φ0 sin φ − sin φ0 cos φ cos(λ − λ0))

This conserves area, and it has no antimeridian seam and no pole singularity near the centre, so cells across ±180°
and cells or hexagons containing a pole need no special case.

Project the densified cell and hexagon, make both counter-clockwise, and clip with **Sutherland–Hodgman**: the
subject is the cell polygon (it may be slightly non-convex after densification) and the clip polygon is the hexagon
(convex on the sphere, and convex enough after projection with 0.25° segments). The overlap is the shoelace area of
the result. The cell area is the shoelace area of the projected cell. Write a small self-contained clipper in
`h3remap.cpp` rather than reusing the private `clippedArea` in `polygons.hpp` (that header is planar lat/lon and
needs `-ffp-contract=off` for bit-exactness with `shapes.py`, which does not apply here).

### 2f. Build in parallel

Split the cells into row bands, one per thread (`threads=0` → `std::thread::hardware_concurrency()`, at most 32).
Each thread appends (hex, point, overlap) triples. Then concatenate, sort by (hex, point) and build the CSR, with
`hexArea` / `hexLat` / `hexLon` filled once per hexagon.

### 2g. `apply(values)`

`values` is a double Arrow array of num_points entries (nulls and NaN are missing; throw if the length is wrong).
For each hexagon: sw = Σ w over valid points, swv = Σ w·v. value = swv / sw (null if sw == 0),
coverage = min(1, sw / hexArea). Output columns `h3`, `latitude`, `longitude`, `value`, `coverage`.

## 3. Python wiring

- `gribtoarrow/h3.py`: the four functions of 1b. Add `_check_method(method)` next to `_check_reader_resolution`.
  Update the module docstring: "Three ways" → four bullet points (A binning, B sampling, C conservative, plus
  `suggest_h3_resolution`), with a sentence on when to use C (summed quantities: precipitation, fluxes, emissions;
  or whenever the hexagons are much coarser than the grid).
- Readers (`gribtoarrow/_reader.py`, base class `_BaseReader`): a weights cache, `_h3_weights(field, resolution)`,
  keyed by `(field.grid_id, resolution)`, under the existing `self._h3_lock`, LRU of at most 2 entries (a global
  0.25° grid at resolution 5 is about 100 MB). Build it from `field._h3_grid()` (lat, lon, (nj, ni)), with
  `longitudes="file"` as `_h3_grid` already does. `None` layout → the ValueError of 1a.
- `to_table`: a new keyword `h3_method`. With `"conservative"`, `build(message)` makes the hexagon table from
  `weights.apply(values)` (values from `message.get_data(names="legacy", longitudes="file")`, column `Values`) and
  prepends the identifying columns of the message. Take them from the first row of `self._field_table(message,
  False)`, or better, factor the code that makes those columns out of `_field_table` so it can be called with a
  row count. Rename to the legacy names (`Latitudes`, `Longitudes`, `Values`) before `_names.apply`. The empty
  result (no message matched) must have the same schema.
- `to_parquet` (`gribtoarrow/_parquet.py`): the same keyword, threaded through like `h3_resolution` (lines ~214,
  ~285, ~337, ~362, ~388, ~417). `layout="normalized"` with conservative → ValueError.
- `cli.py`: `--h3-method {point,conservative}` next to `--h3-resolution` (around line 775), passed through to
  `to_table` / `to_parquet`.
- `gribtoarrow/_core.pyi`: stubs for everything new in 2a. `gribtoarrow/_api.py`: add `h3_method` to the
  `FieldReader` protocol's `to_table` / `to_parquet` if they are declared there.

## 4. Docs

- README "H3 hexagons" section: a short table of A / B / C: what each row is, when to use it, cost. C is for summed
  quantities, and conserves area-weighted totals. Include the timing table from section 6.
- README "What changed in 0.4 (unreleased)": one bullet.
- Docstrings of `to_table` / `to_parquet` for `h3_method`, and of the new functions, in the existing numpydoc style.

## 5. Tests: `tests/test_h3_conservative.py` (new)

Fixtures in `tests/` (see the top of `tests/test_h3.py`): `ecmwfaifs0h.grib` (global regular_ll 0.25°, 1440 × 721,
−180..179.75), `gep01.t00z.pgrb2a.0p50.f003` (global 0.5°, 0..359.5), `lambert_small.grib2` (projected, regional),
`norway.grb` (regional regular_ll), `other_grids_small.grib2` (polar stereographic, reduced Gaussian, rotated),
`missing_values.grib` and `no_bitmap_missing_value.grib2` (missing values),
`antimeridian_east_edge_180.grb` / `antimeridian_west_edge_minus180.grb`,
`data/zarr/stores/era5_like_v2.zarr` (5° Zarr grid). Use low resolutions (0 to 3) in tests to keep them fast.

1. **Weights are complete**: for every point, Σ overlap_km2 = the cell area (compare with
   `geometry.cell_polygons` area, or with Σ over the grid = 4πR² for the global grids, relative 1e-6). Global and
   regional.
2. **Constant field → the same constant** for every hexagon (replace the values with a constant via
   `H3Weights.apply` or a field whose values are constant), relative 1e-12; coverage = 1 for every hexagon of a global
   grid (to 1e-6).
3. **Conservation**: Σ value·coverage·cell_area_km2(h3) = Σ v_i · area_i, relative 1e-9, on a global and a regional
   grid.
4. **Antimeridian**: on `gep01` (0..359.5) and on `ecmwfaifs0h` (−180..179.75), the hexagons whose boundary crosses
   ±180 have coverage ≈ 1, and both files give the same hexagon set at resolution 2. The two antimeridian edge files
   produce finite results.
5. **Poles**: the hexagon of latLng (90, 0) and of (−90, 0) (`h3.cells`) is present, with coverage ≈ 1 and the
   constant value on a constant field.
6. **Pentagons**: for each `h3.pentagons(2)` cell, on a global grid: present, coverage ≈ 1, constant → constant.
7. **Missing values**: a hexagon partly over missing cells has coverage < 1, and its value equals the weighted
   mean over the valid cells only (recompute it in the test from `conservative_weights`); a hexagon wholly over
   missing cells has a null value and coverage 0.
8. **Smooth field sanity**: on the global grid at resolution 2, the conservative value per hexagon is within a
   reasonable tolerance of the `GROUP BY h3` mean of point binning at the same resolution (they are different
   estimators: check a correlation > 0.99, not equality).
9. **Cache**: `to_table` over a file whose messages share a grid builds the weights once (monkeypatch
   `_core.h3_conservative_weights` with a counting wrapper).
10. **API errors**: reduced Gaussian or unstructured grid → ValueError; `with_locations` / `with_shapes` / `with_h3`
    / `geometry=` / `layout="normalized"` → ValueError; `h3_method="conservative"` without `h3_resolution` →
    ValueError; unknown `h3_method` → ValueError.
11. **Shape of the output**: the identifying columns come first, then latitude / longitude / value / coverage / h3;
    `names="v1"` and `"legacy"`; `longitudes="file"`; `h3_resolution="auto"`; the empty reader (a `where` that matches
    nothing) gives an empty table with the same schema; `to_parquet` round trip equals `to_table`; the CLI
    `--h3-method conservative` writes the same table.
12. **Projected and Zarr**: `lambert_small.grib2` and the Zarr store work and conserve (test 3).
13. **Types**: `tests/test_typing.py` keeps passing (the stubs are complete).

## 6. Benchmark: `scripts/bench_h3_conservative.py` (new)

Times, for `ecmwfaifs0h.grib` (global 0.25°) at resolutions 3, 4 and 5: building the weights (cold), `apply` per
message (warm), the number of weights, and `H3Weights.nbytes`. Prints a markdown table for the README.

## 7. Done when

- The acceptance criteria of #44 hold: conservation on a regional and a global file, constant → constant,
  antimeridian / pole / pentagon tests, missing values handled and documented, timing reported, README updated.
- The full test suite passes:
  `CMAKE_PREFIX_PATH=$ROOT/temp_eccodes ZARR_DEPS_ROOT=$ROOT/temp_eccodes uv sync --reinstall-package gribtoarrow`
  then `uv run pytest -q` (no `-n`; about 4 minutes), with
  ROOT = /Users/hugo/Development/cpp/grib_to_arrow (the main checkout holds `temp_eccodes`).
- `uv run ruff check gribtoarrow tests scripts` is clean. (`ruff format` is not used in this repo: do not run it.)
