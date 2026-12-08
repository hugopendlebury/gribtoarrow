# Bringing polarsgeotools features into gribtoarrow: review and plan

Status: plan (2026-12-07). Source reviewed: https://github.com/hugopendlebury/polarsgeotools (Rust, pyo3-polars
plugin, polars pinned to 0.34.2, last change 2026-01; about 1,100 lines of Rust and 400 of Python).

## 1. What polarsgeotools provides

| Function (polars expression) | What it does | Implementation |
|---|---|---|
| `find_nearest` | nearest grid point for each location, on a regular grid given as the unique lat/lon values | sort the unique lats and lons, nearest index per axis, haversine distance |
| `find_nearest_knn_tree` | nearest point on any point set | `kdtree` crate on raw lat/lon (squared euclidean in degrees), haversine distance |
| `find_nearest_multiple` | the k nearest grid points (k up to 144) within `max_distance` km | the k nearest lats × k nearest lons, sorted by haversine distance, filtered |
| `find_nearest_none_null` | the nearest grid point **that has a non-null value**, searching up to `max_distance` km (default 75) | look at the nearest cell; if null, walk the surrounding cells and take the closest non-null one |
| `lookup_timezone` | IANA timezone name for a lat/lon | `tzf-rs` (embedded timezone polygons), cached per coordinate |
| `to_local_in_new_timezone(dt, lat, lon)` (+ `_struct`, `_cache_timezone_string` variants) | convert a datetime to the local wall time of the location | `tzf-rs` + `chrono-tz`, with `ambiguous` = Earliest / Latest / Raise, caches per location and per (location, time) |
| `convert_date_using_timezone(dt, tz)` | the same with a timezone column | `chrono-tz` |

The test data (`test_data/swh.parquet`) is significant wave height: a field that is null over land, which is exactly the
case `find_nearest_none_null` exists for (a coastal station whose nearest cell is land).

## 2. What gribtoarrow already has

- Nearest point for locations, on every grid type, for GRIB and Zarr: `with_locations`, `extract_points`, and the
  standalone `NearestIndex` (C++ k-d tree on the sphere, GIL released). It uses eccodes' spherical law of cosines with
  the grid's own earth radius and the same in-domain rules as eccodes. This **supersedes** `find_nearest` and
  `find_nearest_knn_tree` (which use degree-space euclidean search, wrong near the poles and the 0/360 seam, and a
  fixed haversine radius).
- No "nearest *valid* point", no k nearest neighbours, no interpolation, and no timezone or local time support.

## 3. Verdict per feature

| Feature | Bring it in? | Why |
|---|---|---|
| `find_nearest`, `find_nearest_knn_tree` | **No** | superseded by `NearestIndex` / `with_locations` (correct on the sphere, faster, both formats) |
| `find_nearest_none_null` | **Yes** (high value) | stations near coasts, lakes and grid edges get null today when the nearest cell is masked (sea-only fields such as wave height or SST, land-only fields such as soil moisture). Fits `with_locations` naturally |
| `find_nearest_multiple` | **Yes**, generalised | k nearest neighbours within a distance, in the k-d tree (not k lats × k lons). Also enables inverse distance weighting, a common request for station data |
| `lookup_timezone`, `to_local_in_new_timezone` | **Yes**, as an optional extra | weather data is UTC; users often want local time per station (daily aggregates by local day). Optional dependency `tzfpy` (Python binding of the same `tzf-rs`, MIT, about 2.9 MB wheels for all our platforms), so the core wheel does not grow |
| `convert_date_using_timezone` | **Yes** (small) | a helper over pyarrow compute, no extra dependency |
| the polars plugin / `.geoutils` namespace | **No** | polars plugins are tied to the polars version (the repo is pinned to 0.34 and no longer builds against current polars). gribtoarrow returns Arrow, so `pl.from_arrow(...)` gives polars users everything; the helpers take and return Arrow arrays, which polars passes zero-copy |

Design decisions:
- Local time conversion only goes UTC → local (always unambiguous). `ambiguous=` only matters for local → UTC, which we
  don't need; if added later, keep polarsgeotools' Earliest/Latest/Raise semantics.
- Timezone lookup is done **once per location** (the locations table is small), then joined onto the per-row output
  by the location key, so cost does not grow with the number of fields.
- "Nearest valid" is evaluated **per field** (masks can differ between parameters and levels), but the candidate list
  (k nearest within `max_distance`, sorted by distance) is computed **once per grid** and cached, like the nearest
  index today. For Zarr partial reads, the candidates' grid indexes are added to the planned item set so the block
  planner fetches them too.

## 4. API

```python
reader.with_locations(stations, nearest="valid", max_distance=75)     # fall back to the closest non-null cell
reader.with_locations(stations, neighbours=4, max_distance=50)        # k rows per location, with a `rank` column
reader.with_locations(stations, neighbours=4, interpolate="idw")      # one row per location, inverse distance weighted
reader.with_locations(stations, local_time=True)                      # adds `timezone` and `local_datetime` columns

from gribtoarrow import timezones                                       # optional extra: pip install gribtoarrow[timezones]
timezones.lookup(lats, lons) -> pa.Array[str]
timezones.to_local(timestamps, tz) -> pa.Array[timestamp]               # tz: one name or an array of names
```

Defaults keep today's behaviour exactly (`nearest="cell"`, `neighbours=1`, `local_time=False`), so the output schema
only changes when an option is used. `NearestIndex` gains `query_k(lats, lons, k, max_distance)`.

## 5. Tasks

| ID | Model | Task | Acceptance |
|---|---|---|---|
| G1 | Sonnet | C++: k nearest within a distance in `SphereKdTree` / `NearestIndex.query_k` (GIL released), plus a cached per-grid candidate table for GRIB locations | brute-force equal on random grids incl. seam and poles; existing nearest results bit-identical |
| G2 | Sonnet | `nearest="valid"` and `neighbours=k` / `interpolate="idw"` in `with_locations` for GRIB (C++ location path) and Zarr (`_zarr_locations.py`, partial-read planner), same schema on both | tests on a masked field (fixture with NaN land), GRIB and Zarr agree, schema documented; defaults unchanged |
| G3 | Haiku | `gribtoarrow/timezones.py`: `lookup`, `to_local` on pyarrow arrays, `tzfpy` optional extra in `pyproject.toml`, clear ImportError message | tests (skipped when tzfpy is missing) for London/New York/Sydney incl. DST changes, nulls, ocean points (Etc/GMT±N), polars round trip if polars is installed |
| G4 | Haiku | `local_time=True` in `with_locations` (Python post-processing: per-location timezone joined by key; works for GRIB and Zarr) | tests; columns appended at the end, schema documented |
| G5 | Haiku | README section "Station helpers" (nearest valid, neighbours / IDW, local time), "What changed" entry, credit to polarsgeotools | examples run on fixtures |

Order: G3 can start at once (new module, no overlap). G1 → G2 after the current scattered-points work on
`_zarr_partial.py` is merged (they touch the same planner). G4 after G3 and G2. G5 last.
