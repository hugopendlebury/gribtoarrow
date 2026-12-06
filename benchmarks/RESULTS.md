# Benchmark results: gribtoarrow vs eccodes-python vs xarray + cfgrib

Consolidated report of two runs:

* **run 1** (`results/run1/20261206-021045.json`): gribtoarrow `main` at 318dd0e, before the grid / missing-value fixes.
* **run 2** (`results/20261206-050005.json`): gribtoarrow from branch `grid-fixes-perf`, commit
  `bacf2a4c1e2056e621d18b72facca64580c628fa` ("Fix missingValue without a bitmap, tryGetKey int 0 and 0..360 location
  longitudes"), which also contains the regular_ll nearest-search speed-up and non-regular grid support. This is the
  **final** run: every gribtoarrow row in the tables below is from run 2. eccodes-python and xarray + cfgrib rows are re-run
  in the same session (same libeccodes 2.41.0) except where marked with a dagger (&dagger;) = **carried over from run 1**
  (too slow to repeat, or not re-run; the reason is given in [Which rows are carried over](#which-rows-are-carried-over-from-run-1)).

All numbers are **warm cache** (files already in the OS page cache; no cold run - `purge` needs sudo). Median of 3 timed
runs after 1 warm-up, each run a fresh process (min-max in brackets). `single` marks configurations whose warm-up was
longer than 120 s and were not repeated. Reproduction steps: [README.md](README.md). Raw data: `results/20261206-050005.json`
(run 2) and `results/run1/`, equivalence output `results/verify_*.json` (run 2; run 1 copies in `results/run1/`), probes
`results/probe.json` (run 2) and `results/run1/probe.json`, file hashes `results/manifest.json`.

## Headline: nearest-point extraction (wall seconds per process, peak RSS in MB)

gribtoarrow (fixed build) vs eccodes-python with hand-written index reuse vs xarray + cfgrib. The naive eccodes-python
loop (new index per message) is in the full table below. `n/r` = not run (too slow: more than an hour).

| dataset | N | gribtoarrow | eccodes-python (index reuse) | xarray + cfgrib |
|---|---|---|---|---|
| GFS 0.25 (154 msgs) | 10 | **1.67** s / 155 MB | 1.62 s / 144 MB | 3.58 s / 485 MB |
| | 1,000 | **1.73** s / 156 MB | 7.79 s / 146 MB | 3.67 s / 488 MB |
| | 100,000 | **6.53** s / 230 MB | 620 s &dagger; (single) / 224 MB | 10.74 s / 1154 MB |
| HRRR Lambert (170 msgs) | 10 | **2.81** s / 313 MB | 5.45 s / 303 MB | 22.22 s / 1382 MB |
| | 1,000 | **2.88** s / 314 MB | 317 s &dagger; (single) / 303 MB | 22.41 s / 1392 MB |
| | 100,000 | **8.25** s / 388 MB | n/r (est. > 8 h) | 42.87 s / 1702 MB |
| multi-grid / mixed-edition (714 msgs) | 10 | 1.29 s / 147 MB | **1.13** s / 143 MB | 21.44 s / 216 MB |
| | 1,000 | 1.42 s / 148 MB | **1.30** s / 143 MB | 21.66 s / 219 MB |
| | 100,000 | **10.63** s / 218 MB | 12.64 s / 225 MB | 34.68 s / 745 MB |
| mixed regular_ll + Lambert (52 msgs) | 10 | **1.24** s / 281 MB | 4.07 s / 274 MB | 120 s (single) / 4469 MB |
| | 1,000 | **1.24** s / 282 MB | 339 s (single) / 267 MB | 112 s / 5543 MB |
| | 100,000 | **2.08** s / 333 MB | n/r | 115 s / 5310 MB |

Before the fixes (run 1) gribtoarrow took 621 s on GFS N=100,000, 7.98 s on GFS N=1,000, and failed on every HRRR and mixed
point extraction. See [Before -> after](#before---after-gribtoarrow) below. At N=100,000 the Parquet write (3.4 s GFS, 4.6 s HRRR,
7.1 s multi) is now the largest part of gribtoarrow's wall time; the search itself takes 2.8 s on GFS and 3.2 s on HRRR.

## Environment

| | |
|---|---|
| machine | Apple M2 Pro, 10 cores, 16 GB RAM, macOS 27.2.1 arm64, Python 3.12.6 |
| gribtoarrow, run 2 | 0.3.0 from branch `grid-fixes-perf`, commit `bacf2a4c1e2056e621d18b72facca64580c628fa` (recorded as `machine.gribtoarrow_commit` in the results JSON), built against libeccodes 2.41.0 and installed into the benchmark venv with `uv pip install --reinstall-package` (see README); checked: `_core._setNonRegularNearestMode` exists and `GribReader(hrrr).withLocations(...)` works |
| gribtoarrow, run 1 | 0.2.0, `main` at 318dd0e, built against libeccodes 2.41.0 |
| eccodes-python | 2.41.0 (pinned) |
| cfgrib / xarray / pandas / pyarrow / numpy / scipy | 0.9.15.1 / 2026.12.0 / 3.1.2 / 26.0.1 / 2.5.5 / 1.18.1 |
| **libeccodes actually loaded** | **2.41.0 for all three tools, both runs**: the worker processes of gribtoarrow, eccodes-python and cfgrib all map the same `<prefix>/lib/libeccodes.dylib` (checked with `lsof`, stored in every result entry as `env.libeccodes_loaded`); `eccodes.codes_get_api_version()` = 2.41.0 for eccodes-python and cfgrib. cfgrib has no backend of its own; it uses eccodes-python. Without `ECCODES_DIR` + `ECCODES_PYTHON_USE_FINDLIBS=1`, eccodes-python picks up a different system libeccodes (2.32.1) on this machine, so the pointing is not optional. (A first pass of run 2 was started without `ECCODES_DIR` by mistake, so its eccodes/xarray entries used 2.32.1; they were discarded and re-run, only gribtoarrow's entries from that pass were kept - gribtoarrow does not depend on the variable.) |
| Parquet | pyarrow, zstd level 3, one row group per message, identical for every tool |

## Data (NOAA open data on AWS, cycle 2026-12-01 00z)

| file | source | size | messages | grid |
|---|---|---|---|---|
| `gfs_subset.grib2` | `s3://noaa-gfs-bdp-pds/gfs.20261201/00/atmos/gfs.t00z.pgrb2.0p25.f{000,003,006,012,018,024}` (`.idx` + HTTP Range; t/u/v/gh at 1000/850/700/500/250 hPa, 2t, 10u, 10v, prmsl, apcp) | 123.1 MB | 154 | regular_ll 1440x721 = 1,038,240 pts, lon 0..359.75 |
| `hrrr_f00.grib2` | `s3://noaa-hrrr-bdp-pds/hrrr.20261201/conus/hrrr.t00z.wrfsfcf00.grib2` (whole file) | 135.6 MB | 170 | Lambert conformal 1799x1059 = 1,905,141 pts; some messages carry a bitmap |
| `multi_grid_mixed.grib2` (derived, `make_derived.py`) | EU box 72N-30N 13W-45E (joined across the 0/360 seam) and US box 55N-10N 130W-55W cropped from the GFS messages: EU 0.25 GRIB2 (154), US 0.25 GRIB2 (154), EU 0.5 GRIB2 (154), EU 0.25 GRIB1 (126, lon -13..45), US 0.25 GRIB1 (126, lon -130..-55); interleaved | 45.9 MB | 714 | 5 regular_ll grids x 2 editions |
| `mixed_types.grib` (derived) | 26 EU 0.25 GRIB2 crops interleaved with 26 HRRR messages | 22.8 MB | 52 | regular_ll + Lambert in one file |

GRIB1 conversion (`codes_set(h, "edition", 1)`): t/u/v/gh/2t converted cleanly (252 messages); prmsl failed ("Concept no
match", 12 skipped). GRIB1 vs GRIB2 crop values: max abs diff 0.0034 (GRIB1 packing); crop vs source slice: max 0.055
(re-encoding with 16 bit simple packing). The optional third dataset (ensemble / several cycles) was not done.
Decode scenarios use a subset so the long-format table stays tractable: GFS = messages with step <= 3 h (50 msgs, 51.9 M
rows), HRRR = isobaric t/u/v/gh + 2t/10u/10v (26 msgs, 49.5 M rows), multi/mixed = all messages.

## Equivalence results (`verify.py`, run 2)

Message identity: gribtoarrow and eccodes-python are compared message for message (file index). cfgrib has no index, so
its messages are mapped back from the hypercubes via the `GRIB_*` attributes and joined on
(edition, grid, shortName, paramId, typeOfLevel, level, step). Grid points are joined on coordinates (longitudes
normalised to -180..180), values compared bit-wise (float64 `.view(int64)`); cfgrib was opened with `values_dtype=float64`,
so no float32 tolerance was needed anywhere. cfgrib did not flip or reorder any grid.

| scenario / dataset | gribtoarrow (fixed) vs eccodes-python | xarray + cfgrib vs eccodes-python |
|---|---|---|
| metadata, all 4 datasets | all fields incl. valid time identical for every message (154/170/714/52) | cfgrib recovers 149/158/699/67 "messages" (see dropped list); valid time equal for every matched key |
| decode GFS | 51,912,000 coordinates and values compared, **all bit identical**, 0 missing | 50,873,760 compared, all bit identical; 1 message dropped |
| decode HRRR | 49,533,666 compared, all bit identical | 49,533,666 compared, all bit identical |
| decode multi (GRIB1+GRIB2, 5 grids) | 27,811,770 compared, all bit identical (GRIB1 negative-lon grids included) | 27,292,755 compared, all bit identical; 15 messages dropped |
| decode mixed | 50,557,468 compared, all bit identical | 50,557,468 compared, all bit identical; plus 15 invented all-NaN messages |
| filtered | identical for all 4 datasets | identical for all 4 datasets |
| points GFS N=10/1,000/100,000 | same grid point as eccodes-python (index reuse; naive for the messages it ran) for **every** (message, location): 1,540 / 154,000 / 15,400,000 rows, values bit identical, null/NaN aligned; ties (all at the poles) 0 / 462 / 21,868, resolved identically | see "xarray nearest" below |
| points multi N=10/1,000/100,000 | same point and **bit-identical values** for all 4,032 / 295,820 / 29,180,732 rows, 0 ties, 0 wrong. **The 3 mismatching rows of run 1 (Issue 3) are gone.** Location set per message equals the membership rule for all 714 messages | 27,955,242 rows compared at 100k, same point except 2,880 degree-space nearest differences (<= 10 m excess) |
| points HRRR N=10/1,000/100,000 (new, Lambert) | same point and bit-identical values as eccodes-python index reuse for all 1,700 / 170,000 rows (the 1,000 reuse output is the run 1 one, see carried rows) and as the brute-force cKDTree for all 1,700 / 170,000 / 17,000,000 rows; 16,675,850 non-missing values compared at 100k, bitmap null aligned | xarray + cKDTree: 15,100,000 rows at 100k, same point as gribtoarrow for all, 14,775,850 non-missing values bit identical |
| points mixed N=10/1,000/100,000 (new) | same point and bit-identical values as eccodes-python (reuse) for 260 / 25,948 rows, and as brute force and xarray for 2,595,424 rows at 100k. In-domain rule: 52 (N=1,000) and 4,576 (N=100,000) locations lie outside the Lambert domain and gribtoarrow returns no row for them (0 within 1 m of the threshold); eccodes-python and xarray return a nearest point for them | same |

For every tool and every (message, location) the nearest point was also compared with a **brute-force nearest** (cKDTree
over unit-sphere xyz built from that message's own lat/lon arrays, tie = equal haversine distance within 1e-9 km), the
reported distance with an independent haversine, and the value with the decoded value at the chosen grid point:

* gribtoarrow and eccodes-python: 0 wrong nearest points in every scenario and 0 chosen points off the grid. Reported
  distances agree with the independent haversine for **every row** within 1e-6 km (1 mm), once the **message's own earth
  radius is used**: eccodes reports distances on 6371.229 km for these GRIB2 messages but **6367.47 km for GRIB1**
  (0.9994 x), so GRIB1 and GRIB2 distances of the same place differ by 0.06 % (up to 10 m at 17 km). gribtoarrow matches
  eccodes on this for the regular_ll search.
* The new regular_ll search (on a simple-packed copy of the message) picks **exactly the same point as eccodes in the pole
  ties too**: 462 of 154,000 rows at N=1,000 and 21,868 of 15.4 M at N=100,000 are ties, and all of them are the same point
  as eccodes-python index reuse.
* **Non-regular (Lambert) grids**: the exact unit-sphere k-d tree gives the same point as the brute-force cKDTree for all
  17 M rows at N=100,000 and as eccodes' own nearest search (index reuse) for the 170,000 rows at N=1,000. Values at the chosen points equal the decoded `getData()` values bit for bit, which also validates the
  iterator-to-values index mapping on this grid. Scanning modes other than the ones in the HRRR / GFS / crop files
  and polar / mercator / reduced_gg grids were **not** exercised (no such data in the suite).
* **xarray nearest** (`.sel(method="nearest")` in 0..360, `cKDTree` for HRRR): GFS N=100k: of 14.4 M rows in the 144 unambiguous messages (the 5 ambiguous `tp` keys are excluded), 4,896 are a
  wrong nearest point (seam: locations with lon in (359.875, 360) = (-0.125, 0) snap to 359.75 instead of 0.0, up to 18 km
  further than the real nearest; plus a handful where nearest-in-degrees is not nearest-on-the-sphere, <= 10 m excess) and
  21,456 are pole ties. Everything else is the same grid point with bit identical values. On HRRR the KD-tree approach is
  exact. These are limitations of `sel(method="nearest")`, not of cfgrib decoding.

### 0..360 longitudes and the domain rule (`probe.py`, run 2)

* The same place given as lon and lon + 360 now returns the same rows: on the US 0.25 GRIB2 grid (stored 230..305), the US
  GRIB1 grid (stored -130..-55), the EU GRIB2 and GRIB1 crops, HRRR and GFS, a two-location table (-100 / 260, -0.06 / 359.94)
  gave 2 rows each with the same nearest point and value, and the passthrough `lon` column keeps what the caller sent
  (260.0, 359.94).
* HRRR in-domain rule: a location in Europe, Sydney, the Pacific (35N 140W) and Canada north of the domain (60N 100W)
  produce no row; Florida, the SW part of the domain and CONUS return one (distance 1.1-1.5 km). In the 100k mixed set 4,576 locations are dropped
  (e.g. 25.98N 70.35W and 26.64N 70.44W, over the Atlantic off the SE edge); none is within 1 m of the 0.75 x sqrt(Dx^2+Dy^2) =
  3.18 km threshold.
* Grid cache across editions (probe, `results/probe.json`): unchanged and correct. The cache key includes the edition,
  so GRIB1 and GRIB2 messages of the same area do **not** share an entry; over the first 240 messages five cache entries
  exist, one per (edition, Ni x Nj): GRIB2 233x169, 301x181, 117x85 and GRIB1 233x169, 301x181; every later message with
  the same (edition, grid) re-uses its entry. Results are correct either way (verify above). With the fast search the
  per-grid cost is small (GFS N=1,000: 0.18 s for the first message of a grid), so not sharing across editions costs little.

### Messages cfgrib drops / refuses / invents

| file | messages in file | in cfgrib cubes | which |
|---|---|---|---|
| GFS | 154 | 149 | 5 x `tp` (APCP): every step >= 3 h has two accumulation messages with the same endStep (e.g. `6-12` and `0-12`); cfgrib keeps one |
| HRRR | 170 | 158 | 12 messages: 10 `unknown` (paramId 0, GRIB2 local parameters: atmosphere x3 of 4, surface x3 of 5, pressureFromGroundLayer, heightAboveGround 10 m, nominalTop, heightAboveGroundLayer) and `vucsh`/`vvcsh` (heightAboveGroundLayer, two layers with the same level key). cfgrib keeps one of each colliding group. Also renames: `4lftx` -> `lftx4`, `2t` -> `t2m`, and for `hail`/`wz` on sigma levels cfgrib's level coordinate is the scaled value (0.1, 0.5) while eccodes' `level` key is the integer (0, 1); matched on the remaining key |
| multi | 714 | 699 | 15 x `tp` (3 grids x 5 steps, all GRIB2) |
| mixed | 52 | 67 | none dropped, but **15 invented all-NaN slices**: cfgrib builds full (level x step) hypercubes, so level/step combinations that are not in the file appear as NaN messages |

cfgrib silently keeps one message of an ambiguous group and logs nothing at default level; it merged GRIB1 and GRIB2
messages into separate datasets by edition/grid correctly (19 datasets for `multi_grid_mixed`). On the mixed regular_ll +
Lambert file `open_datasets` needs ~110 s and 5 GB peak RSS (vs 0.5 s / 128 MB for the other two tools).

## Before -> after (gribtoarrow)

Run 1 = gribtoarrow `main` at 318dd0e, run 2 = `bacf2a4`. Wall seconds per process, median.

| scenario | dataset | N | run 1 | run 2 | change |
|---|---|---|---|---|---|
| points | GFS | 10 | 1.73 | 1.67 | none (grid cache dominates) |
| points | GFS | 1,000 | 7.98 | 1.73 | 4.6x faster |
| points | GFS | 100,000 | **621** | **6.53** | **95x faster** (peak RSS 224 -> 230 MB) |
| points | HRRR | 10 / 1,000 | **failed** (`getDataWithLocations` raises, Issue 1) | 2.81 / 2.88 | works |
| points | HRRR | 100,000 | not possible | 8.25 | works |
| points | mixed | 10 / 1,000 / 100,000 | **failed** | 1.24 / 1.24 / 2.08 | works |
| points | multi | 10 / 1,000 / 100,000 | 1.32 / 1.46 / 10.62 | 1.29 / 1.42 / 10.63 | none (small grids) |
| first message of a grid, GFS N=1,000 (cache table) | | | 6.42 s | 0.18 s | 36x faster |
| first message of a grid, HRRR N=10 | | | n/a (failed) | 0.59 s (eccodes index build: 3.42 s) | |
| metadata, decode, filtered | all 4 datasets | | see tables | within 1-2 % | no change (as expected) |
| `tryGetKey("level")` on a level-0 message | | | `'0'` (str) | `0` (int) | fixed |
| value 9999.0 without bitmap, `getDataWithLocations` | | | null | 9999.0 | fixed |
| lon 260 vs -100 on regional grids | | | row dropped | returned | fixed |

The full machine-generated before -> after table (all scenarios, with peak RSS) is at the end of the timing section below.
Peak RSS is within a few MB between the two builds everywhere.

## Timings

Run 2. A dagger marks a row carried over from run 1.

<!-- generated by report.py from 20261206-050005.json (+ rows marked with a dagger carried from 20261206-021045.json) -->


#### Metadata scan

| dataset | tool | wall s median (min-max) | decode/build s | parquet write s | open/scan s | peak RSS MB | rows | Parquet MB | messages |
|---|---|---|---|---|---|---|---|---|---|
| gfs | gribtoarrow | 0.58 (0.57-0.59) | | | 0.24 | 128 | | | 154 |
| gfs | eccodes-python (naive) | 0.57 (0.57-0.58) | | | 0.25 | 124 | | | 154 |
| gfs | xarray + cfgrib | 1.87 (1.85-1.88) | | | 1.48 | 191 | | | 149 |
| hrrr | gribtoarrow | 0.78 (0.77-0.78) | | | 0.44 | 161 | | | 170 |
| hrrr | eccodes-python (naive) | 0.77 (0.76-0.79) | | | 0.45 | 152 | | | 170 |
| hrrr | xarray + cfgrib | 18.98 (18.97-19.04) | | | 18.58 | 1098 | | | 158 |
| multi | gribtoarrow | 0.84 (0.82-0.84) | | | 0.50 | 127 | | | 714 |
| multi | eccodes-python (naive) | 0.84 (0.83-0.86) | | | 0.51 | 125 | | | 714 |
| multi | xarray + cfgrib | 20.91 (20.88-20.93) | | | 20.51 | 172 | | | 699 |
| mixed | gribtoarrow | 0.49 (0.48-0.51) | | | 0.16 | 129 | | | 52 |
| mixed | eccodes-python (naive) | 0.48 (0.48-0.49) | | | 0.17 | 127 | | | 52 |
| mixed | xarray + cfgrib | 111 (111-112) † | | | 110.63 | 5043 | | | 67 |

#### Full decode to long-format Parquet

| dataset | tool | wall s median (min-max) | decode/build s | parquet write s | open/scan s | peak RSS MB | rows | Parquet MB | messages |
|---|---|---|---|---|---|---|---|---|---|
| gfs | gribtoarrow | 9.90 (9.90-9.91) | 2.24 | 7.36 |  | 378 | 51912000 | 88.1 | 50 |
| gfs | eccodes-python (naive) | 10.29 (10.29-10.31) | 2.46 | 7.56 |  | 365 | 51912000 | 88.1 | 50 |
| gfs | xarray + cfgrib | 11.05 (11.01-11.08) | 2.04 | 7.14 | 1.48 | 485 | 50873760 | 87.6 | 49 |
| hrrr | gribtoarrow | 11.38 (11.37-11.38) | 3.64 | 7.44 |  | 633 | 49533666 | 784.2 | 26 |
| hrrr | eccodes-python (naive) | 13.10 (13.07-13.50) | 5.22 | 7.60 |  | 594 | 49533666 | 784.2 | 26 |
| hrrr | xarray + cfgrib | 28.36 (28.29-28.43) | 1.93 | 7.34 | 18.68 | 1581 | 49533666 | 784.1 | 26 |
| multi | gribtoarrow | 6.25 (6.23-6.26) | 1.47 | 4.36 |  | 178 | 27811770 | 58.3 | 714 |
| multi | eccodes-python (naive) | 6.48 (6.41-6.50) | 1.64 | 4.44 |  | 175 | 27811770 | 58.3 | 714 |
| multi | xarray + cfgrib | 26.79 (26.78-26.87) | 1.82 | 4.18 | 20.36 | 238 | 27292755 | 57.8 | 699 |
| mixed | gribtoarrow | 11.39 (11.38-11.44) | 3.42 | 7.68 |  | 451 | 50557468 | 786.2 | 52 |
| mixed | eccodes-python (naive) | 12.87 (12.85-12.88) | 4.92 | 7.69 |  | 418 | 50557468 | 786.2 | 52 |
| mixed | xarray + cfgrib | 120 † | 2.05 | 7.83 | 109.97 | 5208 | 51148123 | 786.2 | 67 |

#### Filtered subset (2 m temperature) to Parquet

| dataset | tool | wall s median (min-max) | decode/build s | parquet write s | open/scan s | peak RSS MB | rows | Parquet MB | messages |
|---|---|---|---|---|---|---|---|---|---|
| gfs | gribtoarrow | 1.70 (1.70-1.71) | 0.51 | 0.91 |  | 374 | 6229440 | 11.1 | 6 |
| gfs | eccodes-python (naive) | 1.76 (1.75-1.76) | 0.56 | 0.94 |  | 362 | 6229440 | 11.1 | 6 |
| gfs | xarray + cfgrib | 3.01 (3.01-3.03) | 0.26 | 0.91 | 1.47 | 453 | 6229440 | 11.1 | 6 |
| hrrr | gribtoarrow | 1.08 (1.07-1.08) | 0.51 | 0.29 |  | 443 | 1905141 | 30.2 | 1 |
| hrrr | eccodes-python (naive) | 1.13 (1.13-1.14) | 0.58 | 0.30 |  | 405 | 1905141 | 30.2 | 1 |
| hrrr | xarray + cfgrib | 19.40 (19.28-19.40) | 0.09 | 0.29 | 18.62 | 1357 | 1905141 | 30.2 | 1 |
| multi | gribtoarrow | 0.98 (0.97-0.98) | 0.41 | 0.19 |  | 148 | 1185966 | 2.4 | 30 |
| multi | eccodes-python (naive) | 1.00 (0.99-1.01) | 0.44 | 0.19 |  | 145 | 1185966 | 2.4 | 30 |
| multi | xarray + cfgrib | 20.97 (20.95-21.00) | 0.08 | 0.18 | 20.31 | 204 | 1185966 | 2.4 | 30 |
| mixed | gribtoarrow | 0.93 (0.92-0.94) | 0.38 | 0.30 |  | 392 | 1944518 | 30.3 | 2 |
| mixed | eccodes-python (naive) | 0.98 (0.98-1.00) | 0.45 | 0.30 |  | 360 | 1944518 | 30.3 | 2 |
| mixed | xarray + cfgrib | 111 (111-112) † | 0.08 | 0.30 | 110.43 | 5482 | 1944518 | 30.3 | 2 |

#### Point extraction (nearest grid point for N locations, all messages)

`extract` = time inside the timed loop excluding Parquet output (xarray: includes cfgrib open in `setup`); wall = whole process. `*` = capped with max_messages (naive eccodes) - extrapolation in the last column; `single` = one run only (too slow to repeat).

| dataset | N | tool | wall s | extract s | setup s | write s | peak RSS MB | messages | rows | est. full-file wall s |
|---|---|---|---|---|---|---|---|---|---|---|
| gfs | 10 | gribtoarrow | 1.67 (1.66-1.67) | 1.28 | 0.11 | 0.04 | 155 | 154 | 1540 |  |
| gfs | 10 | eccodes-python (naive) | 11.37 (10.84-11.38) † | 11.10 |  | 0.05 | 146 | 154 | 1540 |  |
| gfs | 10 | eccodes-python (index reuse) | 1.62 (1.62-1.63) | 1.38 |  | 0.04 | 144 | 154 | 1540 |  |
| gfs | 10 | xarray + cfgrib | 3.58 (3.56-3.59) | 1.68 | 1.47 | 0.04 | 485 | 149 | 1490 |  |
| gfs | 1000 | gribtoarrow | 1.73 (1.72-1.74) | 1.29 | 0.11 | 0.09 | 156 | 154 | 154000 |  |
| gfs | 1000 | eccodes-python (naive)* | 13.30 (13.26-13.31) † | 13.09 |  | 0.00 | 141 | 2 | 2000 | 1008 |
| gfs | 1000 | eccodes-python (index reuse) | 7.79 (7.79-7.82) | 7.50 |  | 0.09 | 146 | 154 | 154000 |  |
| gfs | 1000 | xarray + cfgrib | 3.67 (3.66-3.68) | 1.72 | 1.47 | 0.09 | 488 | 149 | 149000 |  |
| gfs | 100000 | gribtoarrow | 6.53 (6.52-6.57) | 2.76 | 0.12 | 3.40 | 230 | 154 | 15400000 |  |
| gfs | 100000 | eccodes-python (index reuse) single | 620 † | 616.61 |  | 3.51 | 224 | 154 | 15400000 |  |
| gfs | 100000 | xarray + cfgrib | 10.74 (10.72-10.77) | 5.64 | 1.47 | 3.22 | 1154 | 149 | 14900000 |  |
| hrrr | 10 | gribtoarrow | 2.81 (2.80-2.82) | 2.41 | 0.11 | 0.05 | 313 | 170 | 1700 |  |
| hrrr | 10 | eccodes-python (naive)* | 10.43 (10.43-10.49) † | 10.21 |  | 0.00 | 284 | 3 | 30 | 579 |
| hrrr | 10 | eccodes-python (index reuse) | 5.45 (5.45-5.46) | 5.21 |  | 0.05 | 303 | 170 | 1700 |  |
| hrrr | 10 | xarray + cfgrib | 22.22 (22.04-22.34) | 3.15 | 18.61 | 0.05 | 1382 | 158 | 1580 |  |
| hrrr | 1000 | gribtoarrow | 2.88 (2.86-2.88) | 2.42 | 0.11 | 0.10 | 314 | 170 | 170000 |  |
| hrrr | 1000 | eccodes-python (index reuse) single | 317 † | 316.36 |  | 0.10 | 303 | 170 | 170000 |  |
| hrrr | 1000 | xarray + cfgrib | 22.41 (22.32-22.41) | 3.37 | 18.50 | 0.10 | 1392 | 158 | 158000 |  |
| hrrr | 100000 | gribtoarrow | 8.25 (8.24-8.30) | 3.22 | 0.12 | 4.62 | 388 | 170 | 17000000 |  |
| hrrr | 100000 | xarray + cfgrib | 42.87 (42.84-42.94) | 19.66 | 18.53 | 4.28 | 1702 | 158 | 15800000 |  |
| multi | 10 | gribtoarrow | 1.29 (1.26-1.30) | 0.77 | 0.11 | 0.16 | 147 | 714 | 4032 |  |
| multi | 10 | eccodes-python (naive) | 1.27 (1.26-1.28) † | 0.88 |  | 0.17 | 143 | 714 | 4032 |  |
| multi | 10 | eccodes-python (index reuse) | 1.13 (1.13-1.13) | 0.76 |  | 0.17 | 143 | 714 | 4032 |  |
| multi | 10 | xarray + cfgrib | 21.44 (21.42-21.50) | 0.49 | 20.40 | 0.16 | 216 | 699 | 3942 |  |
| multi | 1000 | gribtoarrow | 1.42 (1.41-1.43) | 0.80 | 0.11 | 0.27 | 148 | 714 | 295820 |  |
| multi | 1000 | eccodes-python (naive) | 3.46 (3.46-4.01) † | 2.96 |  | 0.29 | 144 | 714 | 295820 |  |
| multi | 1000 | eccodes-python (index reuse) | 1.30 (1.29-1.30) | 0.82 |  | 0.28 | 143 | 714 | 295820 |  |
| multi | 1000 | xarray + cfgrib | 21.66 (21.60-21.68) | 0.56 | 20.42 | 0.27 | 219 | 699 | 289615 |  |
| multi | 100000 | gribtoarrow | 10.63 (10.61-10.67) | 3.17 | 0.12 | 7.10 | 218 | 714 | 29180732 |  |
| multi | 100000 | eccodes-python (naive)* | 1.73 (1.72-1.73) † | 1.48 |  | 0.03 | 185 | 3 | 122549 | 353 |
| multi | 100000 | eccodes-python (index reuse) | 12.64 (12.58-12.69) | 5.15 |  | 7.26 | 225 | 714 | 29180732 |  |
| multi | 100000 | xarray + cfgrib | 34.68 (34.63-34.77) | 7.15 | 20.36 | 6.77 | 745 | 699 | 28567987 |  |
| mixed | 10 | gribtoarrow | 1.24 (1.23-1.25) | 0.88 | 0.11 | 0.01 | 281 | 52 | 260 |  |
| mixed | 10 | eccodes-python (naive) | 89.03 (88.41-89.21) † | 88.79 |  | 0.02 | 275 | 52 | 260 |  |
| mixed | 10 | eccodes-python (index reuse) | 4.07 (4.07-4.07) | 3.87 |  | 0.01 | 274 | 52 | 260 |  |
| mixed | 10 | xarray + cfgrib single | 120 | 1.14 | 118.73 | 0.01 | 4469 | 67 | 260 |  |
| mixed | 1000 | gribtoarrow | 1.24 (1.24-1.25) | 0.89 | 0.11 | 0.02 | 282 | 52 | 25948 |  |
| mixed | 1000 | eccodes-python (index reuse) single | 339 | 338.82 |  | 0.02 | 267 | 52 | 26000 |  |
| mixed | 1000 | xarray + cfgrib | 112 (112-113) | 1.16 | 110.70 | 0.02 | 5543 | 67 | 26000 |  |
| mixed | 100000 | gribtoarrow | 2.08 (2.08-2.10) | 1.04 | 0.12 | 0.69 | 333 | 52 | 2595424 |  |
| mixed | 100000 | xarray + cfgrib | 115 (114-115) | 2.42 | 111.26 | 0.70 | 5310 | 67 | 2600000 |  |

#### Cache effect (per-message time, N locations; gribtoarrow vs eccodes-python)

| dataset | N | tool | first message s | median of later messages s | max later s | total s (messages timed) |
|---|---|---|---|---|---|---|
| gfs | 1000 | eccodes-python (naive) † | 6.640 | 6.3527 | 6.361 | 19.3 (3) |
| gfs | 1000 | eccodes-python (index reuse) | 6.418 | 0.0070 | 0.007 | 7.5 (154) |
| gfs | 1000 | gribtoarrow | 0.176 | 0.0073 | 0.008 | 1.3 (154) |
| hrrr | 10 | eccodes-python (naive) † | 3.519 | 3.3408 | 3.430 | 10.2 (3) |
| hrrr | 10 | eccodes-python (index reuse) | 3.419 | 0.0100 | 0.192 | 5.2 (170) |
| hrrr | 10 | gribtoarrow | 0.586 | 0.0103 | 0.193 | 2.4 (170) |
| multi | 1000 | eccodes-python (naive) † | 0.269 | 0.0056 | 0.006 | 0.3 (3) |
| multi | 1000 | eccodes-python (index reuse) | 0.255 | 0.0009 | 0.012 | 0.8 (714) |
| multi | 1000 | gribtoarrow | 0.116 | 0.0011 | 0.012 | 0.8 (714) |

#### Before -> after (gribtoarrow only: run 1 = main before the fixes, run 2 = fixed build)

| scenario | dataset | N | run 1 wall s | run 2 wall s | speed-up | run 1 peak RSS MB | run 2 peak RSS MB |
|---|---|---|---|---|---|---|---|
| decode | gfs |  | 9.92 | 9.90 | 1.0x | 377 | 378 |
| filtered | gfs |  | 1.71 | 1.70 | 1.0x | 373 | 374 |
| metadata | gfs |  | 0.59 | 0.58 | 1.0x | 127 | 128 |
| points | gfs | 10 | 1.73 | 1.67 | 1.0x | 149 | 155 |
| points | gfs | 1000 | 7.98 | 1.73 | 4.6x | 151 | 156 |
| points | gfs | 100000 | 621.18 | 6.53 | 95.1x | 224 | 230 |
| decode | hrrr |  | 11.38 | 11.38 | 1.0x | 634 | 633 |
| filtered | hrrr |  | 1.09 | 1.08 | 1.0x | 442 | 443 |
| metadata | hrrr |  | 0.78 | 0.78 | 1.0x | 161 | 161 |
| points | hrrr | 10 | FAILED | 2.81 | | | |
| points | hrrr | 1000 | FAILED | 2.88 | | | |
| decode | mixed |  | 11.56 | 11.39 | 1.0x | 450 | 451 |
| filtered | mixed |  | 0.93 | 0.93 | 1.0x | 391 | 392 |
| metadata | mixed |  | 0.50 | 0.49 | 1.0x | 128 | 129 |
| points | mixed | 10 | FAILED | 1.24 | | | |
| decode | multi |  | 6.29 | 6.25 | 1.0x | 177 | 178 |
| filtered | multi |  | 1.02 | 0.98 | 1.0x | 147 | 148 |
| metadata | multi |  | 0.86 | 0.84 | 1.0x | 126 | 127 |
| points | multi | 10 | 1.32 | 1.29 | 1.0x | 147 | 147 |
| points | multi | 1000 | 1.46 | 1.42 | 1.0x | 147 | 148 |
| points | multi | 100000 | 10.62 | 10.63 | 1.0x | 216 | 218 |


Charts: `results/time_scenarios.png` (scan / decode / filtered, log scale), `results/time_points.png` (point extraction vs N;
the 100,000 GFS reuse and the 1,000 HRRR reuse points are the run 1 values), `results/peak_rss.png`, `results/cache_effect.png`
(time per message).

![scenarios](results/time_scenarios.png)
![points](results/time_points.png)
![rss](results/peak_rss.png)
![cache](results/cache_effect.png)

### Which rows are carried over from run 1

* eccodes-python **naive** points and cache rows (the per-message index build makes them 6 ms x locations x messages; the
  capped ones, flagged `*`, are extrapolated per message as in run 1). The naive multi rows N=10 / 1,000 and the mixed N=10 row
  are complete runs from run 1.
* eccodes-python index reuse: **GFS N=100,000 (620 s)** and **HRRR N=1,000 (317 s)**, single runs of 10 and 5 minutes. Not
  re-run; their outputs were re-verified against the new gribtoarrow output in run 2.
* xarray + cfgrib on `mixed_types.grib` for metadata / decode / filtered (110-120 s and 5 GB each); the points rows for it
  were re-run.
* Everything else (all gribtoarrow rows, eccodes-python metadata / decode / filtered, xarray except the three mixed rows, eccodes
  index reuse except the two above) was re-run in the same session as run 2 with libeccodes 2.41.0 for all tools. The re-runs
  agree with run 1 to within a few percent, so run 1 and run 2 numbers for unchanged tools are interchangeable.
* Mixed eccodes index reuse N=1,000 (339 s) is a new, single run in run 2 (it was not in run 1). HRRR / mixed
  N=100,000 index reuse were not run: 170 (26) messages x 100,000 locations x ~2 ms per location is hours.

### What the numbers say

* **Scan, decode to Parquet, filtered subset:** unchanged by the fixes. gribtoarrow and eccodes-python are within a few percent of
  each other in wall time (GFS decode 9.9 vs 10.3 s, HRRR 11.4 vs 13.1 s); gribtoarrow's decode/table-build phase is 10-30 %
  faster (GFS 2.2 vs 2.5 s, HRRR 3.6 vs 5.2 s) but the Parquet write (7.4 s of ~10 s, identical for all tools) dominates. Both have a flat
  ~125-160 MB RSS for scans and ~0.4-0.6 GB for decodes (one message at a time).
* **xarray + cfgrib** pays for indexing/hypercube building before any value is read: 1.5 s (GFS), 18.6 s (HRRR), 20 s
  (multi, 714 messages / 19 datasets), 110 s and 5 GB (mixed grids), against 0.2-0.5 s for the others. A filtered "2 m
  temperature" query takes 19 s on HRRR (1 message) with cfgrib, 1.1 s with the other two. Once opened, its per-slice
  build (`to_dataframe`) is as fast as the others and the Parquet output is byte-size equivalent.
* **Point extraction, fixed gribtoarrow:** the eccodes nearest search is brute force (about 6.4 ms per location on a GFS message
  and 315 ms per location on an HRRR message), which is what dominated run 1 and what a reuse-aware eccodes-python script
  still pays (GFS N=1,000: 7.8 s, N=100,000: 620 s). gribtoarrow now avoids it: GFS 1.7 s at N=1,000 and 6.5 s at N=100,000,
  i.e. **faster than xarray + cfgrib at every N** on the global grid (3.7 s / 10.7 s there) with 5x less memory (230 MB vs 1.15 GB), and 95x faster than
  eccodes index reuse at 100k. At N=10 gribtoarrow and eccodes reuse are equal (1.67 vs 1.62 s) and 2x faster than xarray.
* **HRRR / Lambert:** 2.8 s (N=10, 1,000) and 8.3 s (N=100,000) against 22-43 s for xarray (which spends 18.5 s opening the file) and
  5.5 s / 317 s for eccodes-python reuse at N=10 / 1,000. Peak RSS 313-388 MB vs 1.4-1.7 GB for xarray.
* **Multi-grid file** (many small grids): gribtoarrow ~ eccodes reuse (1.3 s vs 1.1 s at N=10, 10.6 vs 12.6 s at N=100k), both far
  ahead of xarray's 21-35 s. eccodes reuse is slightly faster at small N (about 0.15 s), within the noise of process start-up and
  the Python wrapper.
* **Mixed regular_ll + Lambert file:** gribtoarrow 1.2 s (N up to 1,000) and 2.1 s at N=100,000 vs 112-120 s / 5 GB for xarray
  and 339 s for eccodes reuse at N=1,000. (N=100,000 returns 2.6 M rows: only the 26 HRRR messages have in-domain locations.)
* At large N the Parquet writer, not the search, is the cost in gribtoarrow (3.4-7.1 s of 6.5-10.6 s at N=100,000), and
  the same writer cost applies to every tool.

## Multi-grid / mixed-edition files

`multi_grid_mixed.grib2`: 714 messages, five distinct grids (EU 0.25 deg 233x169, US 0.25 deg 301x181, EU 0.5 deg 117x85,
each as GRIB2; EU and US 0.25 deg also as GRIB1, lon -13..45 and -130..-55), interleaved per source message. Location sets
(seeded): N = 10/1,000/100,000; the first 26 are hand placed (exactly on the EU/US box edges and corners, 0.01 deg outside
them, on the 0 meridian seam, outside both boxes), the rest are ~40 % inside the EU box only, ~40 % inside the US box only,
~20 % uniform on the globe (mostly inside neither). `mixed_types.grib` is checked with locations inside the HRRR domain
and the US box but outside the EU box (so the 26 EU messages must return no rows), 25-45N 120-70W.

**Membership rule.** Regular lat/lon grids (`common.in_grid_mask`, identical to gribtoarrow's station filtering): a location
is in a regular_ll message's grid if lat is within [min, max] of first/last point latitudes (inclusive) and its longitude
(normalised to -180..180; since the fix 0..360 inputs are normalised the same way) lies on the eastward interval from the
first to the last point's longitude (mod 360, inclusive), unless the grid is global. **Non-regular grids** (gribtoarrow
>= bacf2a4): in the domain if the distance to the nearest grid point is <= 0.75 x sqrt(Dx^2 + Dy^2) (3.18 km on HRRR),
or 1.5 x the median spacing when Dx/Dy are not defined. eccodes-python: nearest is called only for in-grid locations of each
message; for an out-of-grid point on a regional regular_ll grid `codes_grib_find_nearest` **raises `OutOfAreaError`** ("The
point is out of the grid area", probe: EU message, -60N 100E) rather than returning garbage; on a Lambert grid it returns the
nearest point for any location, however far away, as does the xarray + cKDTree benchmark code. xarray: cfgrib splits the file
into one dataset per grid/edition (19 datasets, 15 of the 714 messages lost); the benchmark code does nearest per cube only
for in-grid locations and shifts each location's longitude into the cube's own convention (cfgrib keeps -13..45 for the EU
grid, 230..305 for the US GRIB2 grid, -130..-55 for GRIB1).

| check (`verify_multi_points_*`, `verify_mixed_points_*`) | result (run 2) |
|---|---|
| set of locations returned per message vs the membership rule | gribtoarrow: **0 missing, 0 extra over all 714 messages at N=10, 1,000 and 100,000** (incl. exact-edge locations inside and 0.01 deg outside ones excluded); mixed: 0 missing / 0 extra with the in-domain rule for the 26 HRRR messages and 0 rows for the 26 EU messages |
| nearest point vs brute force on the message's own lat/lon arrays (GRIB1 and GRIB2 messages of the same region both) | gribtoarrow 29,180,732 rows at N=100k: **same point 29,180,732, ties 0, wrong 0**; eccodes-python index reuse same; naive eccodes (first 3 messages, 122,549 rows) same; xarray: 27,955,242 rows, 2,880 differ (degree-space nearest vs great-circle, excess <= 10 m), 0 ties, 0 off-grid |
| GRIB1 negative longitudes (US 0.25, lon -130..-55) | no wrong nearest point, no distance error: the old eccodes negative-longitude nearest bug does not occur in 2.41.0 |
| 0..360 inputs | the same place at lon and lon + 360 returns the same row on the US/EU GRIB1 and GRIB2 grids (probe) |
| reported distance vs independent haversine | all rows within 1e-6 km using each message's own radius (GRIB1: 6367.47 km, GRIB2: 6371.229 km) |
| values | gribtoarrow == eccodes-python bit for bit at **every** chosen point (run 1: all but 3, Issue 3); xarray bit identical |
| decode (all 714 messages, 27.8 M rows) | gribtoarrow == eccodes-python bit identical for all rows; cfgrib bit identical for the 699 messages it exposes |

Timings on the multi-grid file (N, wall s): N=10 gribtoarrow 1.29, eccodes naive 1.27 &dagger;, reuse 1.13, xarray 21.4; N=1000 1.42 /
3.46 &dagger; / 1.30 / 21.7; N=100k 10.6 / (353 extrapolated from 3 messages &dagger;) / 12.6 / 34.7. Decode 6.25 / 6.48 / - / 26.8 s;
metadata 0.84 / 0.84 / - / 20.9 s. Cache effect (N=1,000): gribtoarrow 0.8 s for all 714 messages (first message of a grid
0.12 s, later ones 1.1 ms median), same as index reuse.

Messages cfgrib drops or invents in these files: the 15 `tp` messages listed above (multi), and in `mixed_types.grib` 15
phantom all-NaN slices (zero dropped). cfgrib refused nothing outright, but a user who counts messages by looking at the
datasets would see 699 instead of 714 (multi) and 67 instead of 52 (mixed).

## Issues found in gribtoarrow

Issues 1-5 were found in run 1 on `main` (318dd0e) and are **all fixed in `bacf2a4`** (branch `grid-fixes-perf`); run 2
re-ran every reproduction and equivalence check against the fixed build. They were reported, not fixed, by this benchmark task.
The original reproductions are kept for reference (`results/run1/probe.json` has the run 1 output, `results/probe.json` run 2).

1. **FIXED. `getDataWithLocations()` raised on Lambert (HRRR) grids.** `GribMessage::getLatitudeOfLastPoint` read the key
   `latitudeOfLastGridPointInDegrees`, which is not defined for `gridType=lambert` (error -10).

   ```python
   import pyarrow as pa
   from gribtoarrow import GribReader
   r = GribReader("benchmarks/data/hrrr_f00.grib2").withLocations(pa.table({"lat": [40.0], "lon": [-100.0]}))
   next(iter(r)).getDataWithLocations()
   # run 1: GribException: Error calling codes_get_long got error code -10 Whilst trying to get key latitudeOfLastGridPointInDegrees
   # run 2: returns the row
   ```
   Run 2: HRRR and mixed point extraction work at N=10 / 1,000 / 100,000; results equal the brute-force nearest and
   eccodes-python bit for bit (see Equivalence). Lambert is the only non-regular grid type in the data; polar stereographic,
   mercator and reduced_gg were not exercised.

2. **FIXED. Nearest-point search was O(locations x grid points).** GFS N=100,000 took 621 s (xarray 10.8 s), the first
   message of every distinct grid paid ~6.4 ms per location. Run 2: 6.53 s (95x) with identical results, including the
   pole ties. Run 2 first message of a GFS grid at N=1,000: 0.18 s instead of 6.4 s.

3. **FIXED. `getDataWithLocations()` turned a genuine 9999.0 into null.** It applied `missingValue` even without a bitmap.
   Repro: message 240 of `multi_grid_mixed.grib2` (GRIB1 `gh` 250 hPa, step 6 h, no bitmap), grid index 4617 (67.25N
   34.5E): `getData()` and `getDataWithLocations()` both return 9999.0 in run 2 (run 1: null). The multi N=100,000
   verification now has 0 value mismatches in 29,180,732 rows (run 1: 3).

4. **FIXED. `tryGetKey` returned `'0'` (str) for the integer 0.** Run 2: `tryGetKey("level")` is `0` (int) on the msl message, `250`
   on a 250 hPa message.

5. **FIXED. Locations in 0..360 were silently dropped on regional grids.** Run 2: lon -100 and lon 260 both return a row on
   the GRIB2 and GRIB1 US grids (and on the EU crops, HRRR and GFS), with the same nearest point and value; the passthrough `lon`
   keeps the caller's value.

### New observations in run 2 (no new bugs found)

* **Behaviour difference, by design:** on non-regular grids gribtoarrow now **drops locations outside the domain** (distance to
  the nearest point > 0.75 x sqrt(Dx^2+Dy^2)), while eccodes-python (and any KD-tree script) return the nearest point however far
  away. In the benchmark this affects only the mixed N=1,000 / 100,000 sets (52 / 4,576 locations over the Atlantic east of
  Florida, each missing from the 26 HRRR messages). A user who joins the output to the input locations must expect missing rows
  for Lambert files; the 3.18 km threshold is not configurable here. Documented, not a defect.
* `nearestlongitude` on HRRR is returned in the grid's own convention (0..360, e.g. 259.99) next to the caller's `lon`
  (-100), same as the GRIB2 GFS/US grids; consistent with `getData()`, but joins on longitude need the normalisation.
* The cache is still per (edition, grid): GRIB1 and GRIB2 crops of one area do not share a search index (harmless now: one
  fast search per grid).
* Not exercised (no data): scanning modes other than HRRR's and GFS's, polar stereographic / mercator / reduced_gg grids,
  rotated lat/lon, and N larger than 100,000.
* No wrong values, no wrong nearest points, no crashes and no memory growth in run 2: gribtoarrow and eccodes-python are bit
  identical on ~180 M decoded values and on all ~64 M nearest-point rows verified (GFS 15.4 M, HRRR 17 M, multi 29.2 M, mixed
  2.6 M incl. 100k sets); against brute force there are 0 wrong points on all of them.

## Caveats

* One machine (M2 Pro 16 GB, shared with other applications), warm cache only. While the `mixed_types` and `multi` xarray
  configurations ran the machine was swapping (about 4.9 GB swap in use in run 1; cfgrib needs 5 GB there), so those xarray
  timings are probably pessimistic; the run 2 re-runs gave the same numbers (111-120 s).
* Slow configurations were run once (`single`), naive eccodes-python nearest search was capped with `--max-messages` and
  extrapolated per message (flagged `*`). eccodes-python index reuse was not run at all for HRRR / mixed N=100,000
  (hours); xarray was not capped.
* Rows marked with a dagger are from run 1 (listed above); they were measured with the same libeccodes and machine on
  the same day but not in the same hour as run 2.
* The HRRR decode benchmark uses a 26-message subset (49.5 M rows) and GFS the step <= 3 h half (51.9 M rows), not the
  complete files, to keep the long-format table at a size every tool can write.
* The eccodes-python tool's missing-value rule was corrected after the first full run of run 1 (a value equal to
  `missingValue` is only missing where the message has a bitmap). All its entries were re-run except the two slow ones
  (GFS N=100k reuse, HRRR N=1000 reuse), whose outputs were verified bit identical against the fixed gribtoarrow.
* xarray distances are computed by the benchmark (haversine, 6371.229 km), cfgrib does not provide them; `sel(nearest)` is
  evaluated in 0..360 as the task asked and its seam error is a property of that method.
* Optional dataset 3 (ensemble / several cycles) was not run. float32 cfgrib output was not measured (float64 used).
* Benchmark env: `uv.lock` points at the relative path `..` (this worktree's gribtoarrow); the run 2 build was installed from
  a separate checkout with `uv pip install --reinstall-package` (README), so the lock file does not describe the run 2
  environment; the commit is in the results JSON instead.

## Remote subsetting: from_url vs Herbie

How long does it take to get a handful of messages out of NOAA's big GRIB files on AWS S3 into a long-format Arrow table, with
`GribReader.from_url(url, where=regex)` and with Herbie (+ xarray / cfgrib)? Harness: `remote_bench.py`, checks:
`remote_verify.py`, tables: `remote_report.py` (README: "Remote subsetting benchmark"). Raw data:
`results/remote-20261206-085920.json` (the 5-repetition run, the main results below),
`results/remote-20261206-081234-goodlink-partial.json` (a run that was cut short by network trouble; only its first
repetition is complete, it was measured on a faster link and is listed separately) and `results/remote_verify.json`.

**Network timings depend on the link. Read these numbers as "what happened on this link in this hour", not as constants.**

### Method

* **Data / cycle:** NOAA GFS 0.25 deg (`pgrb2.0p25`) and HRRR conus `wrfsfc` on the public S3 buckets, **model run
  2026-12-06 00z for every tool**. GFS 06z / 12z / 18z were still 404 (HRRR 06z existed), so 00z was the one common cycle
  (checked with `curl -I` on the `.idx` files).
* **Tools:** `gta` = `GribReader.from_url(url, where=regex).to_table()` (default number of decoding threads; `gta_w1` is the
  same with `max_workers=1`). `herbie` = `Herbie(...).xarray(regex)` (cfgrib engine, float32), one `Herbie` object per file in
  a loop. `FastHerbie` (S3 only) = `FastHerbie(...).xarray(regex)` (threads over the files). `herbie_gta` =
  `Herbie.download(regex)` to a local subset file, then `GribReader(local_file).to_table()`, which separates the transfer from the decode.
* **Variants:** `long` = every grid point, long format. `points` = nearest grid point of 1,000 seeded locations
  (gribtoarrow `with_locations`; Herbie `.sel(method="nearest")` on the regular GFS grid, a scipy `cKDTree` over the 2-D
  lat/lon of the HRRR grid, built once per run).
* **Scenarios:** S1 GFS f000 `:TMP:2 m above ground:` (1 message). S2 GFS f000 TMP/UGRD/VGRD/HGT at 1000/850/500 mb (12).
  S3 GFS 2 m TMP f000-f015 every 3 h (6 files, 6 messages). S4 HRRR wrfsfcf00 2 m TMP (1). S5 HRRR f00 TMP/UGRD/VGRD at
  850/700/500 mb + TMP 2 m + UGRD/VGRD 10 m (12 messages).
* **Measurement:** fresh process per run; an untimed first pass (also the verification pass), then 5 timed runs per
  configuration, **interleaved tool by tool** (all tools of scenario 1, then scenario 2, ..., then repetition 2) so link
  drift hits all tools alike. Median (min-max). Wall time and peak RSS come from the parent (`wait4`), so they include
  interpreter start and imports (about 0.2 s). The Herbie cache directory (`benchmarks/data/herbie_cache`, passed explicitly
  as `save_dir`; `~/.config/herbie/config.toml` is not used) was wiped before every run, so every Herbie run fetches the
  `.idx` and the data and writes a subset file. 1,000 locations, same seed for every tool.
* **Counting:** Herbie's requests by wrapping `requests.sessions.Session.send`; gribtoarrow's by wrapping its urllib fetch
  functions. "MB downloaded" is the sum of the response bodies (index + ranges; a HEAD has none), decimal MB.
* **Phases:** gta: `index` (the `.idx` GET inside `from_url`), `ranges` (all range requests), `decode` (`to_table`).
  Herbie: `init` (its two existence HEADs per file, plus the first `import herbie`, which I estimate at 0.2-0.3 s from the
  difference between S1 and S3 per file), `index` (`.idx` GET + regex), `download` (`Herbie.download`), `cfgrib` (open + load +
  Herbie bookkeeping), `to Arrow` (xarray to the common table).
* **Environment:** Apple M2 Pro, 10 cores, macOS 27.2.1 arm64, Python 3.12.6, uv 0.10.0. gribtoarrow 0.3.0 at commit
  `1e305070e4dfd888403d30c971be8358f927ba5f` (branch `bytes-and-parallel`, built against the thread-enabled libeccodes
  **2.41.0**), herbie-data 2025.12.0, cfgrib 0.9.15.1, eccodes-python 2.41.0 (the same libeccodes via `ECCODES_DIR` +
  `ECCODES_PYTHON_USE_FINDLIBS=1`), xarray 2026.12.0, requests 2.34.2, pandas 3.1.2, pyarrow 26.0.1, numpy 2.5.5,
  scipy 1.18.1, pyproj 3.8.0.

### The link

One ranged GET of 32 MB from the middle of the GFS f000 file (one connection) and 5 HEADs of the `.idx`, measured by the driver:

| time (UTC, 2026-12-06) | when | one-connection throughput | time to first byte, ranged GET | HEAD of the .idx (median) |
|---|---|---|---|---|
| 08:12 | start of the partial run | 7.2 MB/s (60 Mbit/s) | 0.33 s | 0.32 s |
| 09:01 | start of the main run | 0.23 MB/s (2 Mbit/s) | 0.45 s | 0.60 s |
| 09:23 | | 0.56 MB/s (5 Mbit/s) | 0.38 s | 0.35 s |
| 09:38 | | 0.56 MB/s (5 Mbit/s) | 0.31 s | 0.36 s |
| 09:46 | end of the main run | 0.63 MB/s (5 Mbit/s) | 0.32 s | 0.37 s |

The link to S3 degraded at about 08:40 (the first attempt saw connection resets and read timeouts in every tool and was
stopped, its first repetition is kept) and had **not recovered** an hour later when the main run was made: 2-5 Mbit/s for a single
connection against 60 Mbit/s before, round trips of 0.3-0.5 s throughout. The main run is therefore **bandwidth-bound**: S2
moves 9.2 MB in about 9-10 s with gribtoarrow's 8 parallel connections, which is only about 1 MB/s in total.

### Results, main run (5 repetitions, 09:01-09:46 UTC, slow link)

Median wall seconds (min-max), MB downloaded, HTTP requests (median per run), peak RSS in MB. Variant `long`:

| scenario | tool | wall s | MB downloaded | requests | peak RSS MB |
|---|---|---|---|---|---|
| S1 GFS 2 m, 1 msg | gribtoarrow `from_url` | **2.11** (1.86-2.61) | 0.90 | 2 | 244 |
| | Herbie + xarray | 3.49 (3.12-4.42) | 0.90 | 4 | 260 |
| | Herbie download + gribtoarrow | 3.07 (2.93-4.01) | 0.90 | 4 | 276 |
| S2 GFS, 12 msgs | gribtoarrow `from_url` | **10.45** (5.08-11.56) | 9.20 | 8 | 1139 |
| | gribtoarrow, 1 decode thread | 12.43 (8.52-19.30) | 9.20 | 8 | 1087 |
| | Herbie + xarray | 12.70 (11.86-16.09) | 9.20 | 10 | 900 |
| | Herbie download + gribtoarrow | 15.21 (13.80-24.71) | 9.20 | 10 | 1156 |
| S3 GFS, 6 files | gribtoarrow `from_url`, loop | **11.98** (11.82-14.24) | 5.45 | 12 | 731 |
| | Herbie + xarray, loop | 16.18 (14.92-18.00) | 5.45 | 24 | 598 |
| | FastHerbie + xarray | 12.82 (11.23-13.83) | 5.45 | 24 | 593 |
| | Herbie download + gribtoarrow | 16.81 (14.71-20.94) | 5.45 | 24 | 760 |
| S4 HRRR 2 m, 1 msg | gribtoarrow `from_url` | **2.39** (1.98-3.81) | 1.15 | 2 | 353 |
| | Herbie + xarray | 4.01 (3.12-4.78) | 1.15 | 4 | 347 |
| | Herbie download + gribtoarrow | 2.87 (2.70-5.14) | 1.15 | 4 | 384 |
| S5 HRRR, 12 msgs | gribtoarrow `from_url` | **11.81** (11.14-13.32) | 10.97 | 9 | 2002 |
| | gribtoarrow, 1 decode thread | 14.96 (11.40-22.55) | 10.97 | 9 | 1894 |
| | Herbie + xarray | 19.54 (12.49-20.51) | 10.97 | 11 | 1310 |
| | Herbie download + gribtoarrow | 16.27 (13.99-21.01) | 10.97 | 11 | 2015 |

Variant `points` (nearest grid point of 1,000 locations, so 1,000 rows per message and little memory):

| scenario | tool | wall s | MB downloaded | requests | peak RSS MB |
|---|---|---|---|---|---|
| S1 | gribtoarrow `from_url` | **2.27** (1.84-2.96) | 0.90 | 2 | 155 |
| | Herbie + xarray | 3.45 (3.30-4.17) | 0.90 | 4 | 235 |
| | Herbie download + gribtoarrow | 3.01 (2.85-3.18) | 0.90 | 4 | 186 |
| S2 | gribtoarrow `from_url` | **9.75** (4.72-12.90) | 9.20 | 8 | 323 |
| | gribtoarrow, 1 decode thread | 6.67 (5.02-12.70) | 9.20 | 8 | 174 |
| | Herbie + xarray | 13.25 (11.71-17.65) | 9.20 | 10 | 293 |
| | Herbie download + gribtoarrow | 12.14 (10.44-23.50) | 9.20 | 10 | 344 |
| S3 | gribtoarrow `from_url`, loop | 12.30 (9.90-13.64) | 5.45 | 12 | 164 |
| | Herbie + xarray, loop | 16.28 (14.80-17.20) | 5.45 | 24 | 278 |
| | FastHerbie + xarray | 12.61 (10.85-14.77) | 5.45 | 24 | 320 |
| | Herbie download + gribtoarrow | 16.67 (16.10-17.90) | 5.45 | 24 | 195 |
| S4 | gribtoarrow `from_url` | **2.70** (2.34-3.48) | 1.15 | 2 | 280 |
| | Herbie + xarray | 3.95 (3.71-5.13) | 1.15 | 4 | 400 |
| | Herbie download + gribtoarrow | 3.62 (3.42-4.94) | 1.15 | 4 | 312 |
| S5 | gribtoarrow `from_url` | **9.51** (8.91-18.04) | 10.97 | 9 | 524 |
| | gribtoarrow, 1 decode thread | 11.09 (6.93-14.78) | 10.97 | 9 | 314 |
| | Herbie + xarray | 20.17 (16.76-23.82) | 10.97 | 11 | 557 |
| | Herbie download + gribtoarrow | 16.28 (12.01-21.61) | 10.97 | 11 | 537 |

The 1-thread gribtoarrow rows of S2 / S5 `points` are faster than the default-thread rows only because the transfer, which
varies a lot with the link, dominates; the `decode` phase itself is 0.20 vs 0.27 s. They do not show that fewer threads are faster.

### One repetition on the faster link (08:12-08:38 UTC; 60 Mbit/s measured at 08:12; `long`, `points` in brackets)

Single runs, so no spread is known. This is an anecdote that shows how much the transfer phase moves with the link, not a result.

| scenario | gribtoarrow `from_url` | Herbie + xarray | Herbie download + gribtoarrow |
|---|---|---|---|
| S1 | 1.95 s (1.96) | 5.06 s (3.38) | 2.96 s (3.22) |
| S2 | 6.33 s (8.14) | 14.93 s (10.84) | 17.28 s (9.41) |
| S3 | 11.12 s (9.50) | 14.34 s (17.05); FastHerbie 12.98 (13.08) | 14.12 s (14.45) |
| S4 | 2.01 s (2.21) | 3.14 s (3.65) | 2.97 s (4.97) |
| S5 | 12.62 s (5.74) | 10.92 s (12.80) | 14.74 s (13.66) |

(A smoke run made just before, also on the fast link and not kept, gave `long` S2 2.9 s vs 9.2 s, S3 8.6 s vs 14.3 s and
S5 4.4 s vs 10.7 s for gribtoarrow vs Herbie: the same direction, smaller gribtoarrow times. The same configuration varies
2-4x between runs on this link; S5 `long` above even has Herbie ahead.)

### Phase breakdown (main run, median seconds inside the worker process)

`long` variant. The `points` variant differs only in `decode` / `to Arrow`, see the `remote_report.py` output.

| scenario | tool | worker | phases |
|---|---|---|---|
| S1 | gribtoarrow | 1.91 | index 0.47, ranges 1.07, decode 0.16 |
| | Herbie + xarray | 3.26 | init (2 HEADs + import) 1.01, index 0.50, download 1.19, cfgrib 0.40, to Arrow 0.01 |
| S2 | gribtoarrow | 10.09 | index 0.47, ranges 9.24, decode 0.21 |
| | Herbie + xarray | 12.46 | init 1.02, index 0.50, download 10.17, cfgrib 0.61, to Arrow 0.18 |
| S3 | gribtoarrow (6 files in a loop) | 11.72 | index 2.83 (6 GETs), ranges 8.38, decode 0.33 |
| | Herbie + xarray (loop) | 15.97 | init 4.67, index 2.99, download 7.73, cfgrib 0.50, to Arrow 0.09 |
| | FastHerbie | 12.60 | init 1.06, download + cfgrib 11.16, to Arrow 0.08 |
| S4 | gribtoarrow | 2.19 | index 0.35, ranges 1.44, decode 0.25 |
| | Herbie + xarray | 3.80 | init 1.01, index 0.39, download 1.82, cfgrib 0.42, to Arrow 0.02 |
| S5 | gribtoarrow | 11.29 | index 0.39, ranges 10.40, decode 0.36 |
| | Herbie + xarray | 19.21 | init 1.07, index 0.39, download 16.46, cfgrib 0.77, to Arrow 0.31 |

* **Same payload.** Herbie and gribtoarrow download exactly the same bytes in every scenario (0.90, 9.20, 5.45, 1.15 and
  10.97 MB: the `.idx` of each file plus the selected messages) with the same number of range requests (S2: 7, S5: 8; Herbie
  fetches each contiguous group of `.idx` lines, gribtoarrow merges touching ranges, which is the same thing here). Herbie
  adds two HEADs per file (existence of the GRIB and of its `.idx`): 24 requests vs 12 for S3.
* **Where the difference comes from** on this link: (1) Herbie's two HEADs and set-up, about 0.8-1.0 s per file, which is
  half of S1's total and 4.7 s of S3's 16 s; (2) cfgrib's open and load of the subset file, 0.4-0.8 s; (3) the range GETs,
  which gribtoarrow issues from 8 threads and Herbie one after the other. On a bandwidth-bound link (3) is worth little (S2
  download 10.2 s vs 9.2 s); on the faster link the single S2 repetition was 6.3 s vs 14.9 s. `herbie_gta` (Herbie's sequential
  transfer, then a local gribtoarrow read) lands between the two or at Herbie's level, i.e. the transfer is where the
  time goes and decoding is not.
* **Decoding is small next to the transfer** here: 0.16-0.36 s for gribtoarrow's `long` decode against 0.4-0.8 s for cfgrib's open and load.
  `max_workers=1` roughly doubles `decode` for 12 messages (S2 0.46 vs 0.21 s, S5 0.74 vs 0.36 s) and makes no difference for one message.
* **S3, files in a loop.** gribtoarrow's six `from_url` calls ran one after the other, which costs six index round trips
  (2.8 s) plus the ranges. FastHerbie (threads over the files) finished at about the same time (12.8 s vs 12.0 s) and was
  21% faster than Herbie in a loop (16.2 s). A thread pool around `from_url` was not measured. The link capped the
  total throughput at roughly 0.6-1 MB/s, so parallelism over files could show little benefit.
* **Memory.** gribtoarrow's `long` runs have the highest peak RSS (S5 2.0 GB against 1.3 GB). That is the table itself:
  float64 `Latitudes`, `Longitudes`, `Values` plus identifying columns for 22.9 M rows, held by `to_table()` and then
  concatenated, against float32 arrays in xarray (the harness builds the same long columns from Herbie's data afterwards, and
  its table is smaller only because of the float32 values). Use `reader.map` to process one message at a time. For `points`
  both tools are in the 150-560 MB range.

### Equivalence (`remote_verify.py`, `results/remote_verify.json`)

* **Messages.** Every tool returns the same set of messages, keyed by (shortName, typeOfLevel, level, step), as gribtoarrow:
  1, 12, 6, 1 and 12 messages in S1-S5, none missing, extra or duplicated. cfgrib merged and dropped nothing in these requests. It
  renames variables (`2t` becomes `t2m`, `10u` becomes `u10`, `10v` becomes `v10`; `t`, `u`, `v`, `gh` keep their names), so the
  harness uses the `GRIB_shortName` and `GRIB_typeOfLevel` attributes, which match eccodes'. Herbie returns one dataset for S2 and
  a **list of three datasets for S5** (isobaric levels, 2 m, 10 m); a user has to merge or index them.
* **`.idx` lines.** No wgrib2 sub-message lines (`n.1`, `n.2`) in the six GFS and one HRRR `.idx` files used, and none of the
  selected lines is a duplicate. Duplicate-looking lines exist in GFS `f003` and `f006` (two pairs of APCP / ACPCP `surface` lines
  with the same description at consecutive offsets); no scenario selects them. The other forecast hours were not checked.
* **Values, `long` variant.** Joined on the coordinates (longitude modulo 360, rounded to 1e-6 deg; in fact all grids came back
  in the same order) and compared as float32 (cfgrib's default is float32, and Herbie does not change it; that is a
  Herbie / cfgrib default, not a gribtoarrow difference): **bit identical for every grid point**, 1,038,240 / 12,458,880 /
  6,229,440 / 1,905,141 / 22,861,692 rows in S1 / S2 / S3 / S4 / S5, 0 mismatches, NaN aligned with null. FastHerbie the same (S3).
* **`herbie_gta` and `gta_w1` are exactly equal to `gta`** (float64, row by row) in every scenario and variant.
* **Nearest points.** HRRR (2-D lat/lon, cKDTree): Herbie and gribtoarrow pick the same grid point as a brute-force cKDTree
  on unit-sphere xyz for all 1,000 locations, and the values are identical. GFS: gribtoarrow agrees with the brute-force
  search for all 1,000 locations (996 agree, 4 are exact distance ties). **Herbie's `.sel(method="nearest")` returns a
  wrong point for 3 of the 1,000 locations**, all at longitudes between 359.875 and 360 deg (i.e. just west of the 0 meridian),
  where the nearest grid column is 0 deg but a 0..360 axis only has 359.75 on that side. Example: (51.5 N, 0.06 W, central London)
  gets (51.5, 359.75) instead of (51.5, 0.0), 3.2 times too far. Those locations also get a different value (3 mismatches in S1,
  44 in S2 over 12 messages, 15 in S3 over 6 messages). It is the known seam error of `.sel(nearest)` on a 0..360 axis, not
  Herbie-specific, and the 3 locations are among the benchmark's deliberately placed special points (random uniform
  longitudes would hit the 0.125 deg strip about 0.3 times per 1,000). Checked on one message per scenario; the messages of a file share the grid.

### Caveats

* **One link, one hour, one machine.** The main run was made while the link to S3 gave 2-5 Mbit/s per connection; the
  repetition on the fast link is a single run. Absolute numbers (and how much the 8 concurrent connections help) will differ
  with your link and region. The round trip (0.3-0.5 s here) is what the fixed costs (HEADs, `.idx`) scale with. In the main run
  gribtoarrow's median is below every Herbie variant's in all 10 scenario / variant pairs, but for S5 `long` the min-max ranges
  overlap and on the fast link's single repetition Herbie was ahead there.
* This is not a decoder benchmark: the decode is the same libeccodes 2.41.0 in all tools, and in the one-message scenarios
  (S1, S4) the whole difference is the fixed cost of about 1-1.5 s. Herbie's `xarray()` is a `download` plus a cfgrib open that
  gribtoarrow does not need; gribtoarrow's saving is the existence HEADs, the subset file on disk, the cfgrib open of that
  file and (with several ranges) the concurrent range requests.
* Herbie was used as a user would (defaults: `remove_grib=True`, float32; explicit `save_dir`; cache wiped so it always
  downloads). A warm Herbie cache would remove its network cost on a repeated request, which this benchmark does not measure.
* `long` tables: gribtoarrow's are float64 with identifying columns, Herbie's are float32 arrays converted by the harness
  with the same columns; the RSS comparison reflects that.
* HRRR `points`: Herbie's cKDTree is built once per run (about 0.5 s of its `to Arrow` phase for one message); a user with a
  precomputed index would not pay it.
* The untimed first pass is also the warm-up (DNS, TLS) and the source of the tables that `remote_verify.py` checks, so verified
  runs are not the timed ones; the timed runs' row and message counts match the first pass (recorded in the JSON).
* The driver retries a failed timed run up to 3 times and records `failed_attempts`; none was needed in the main run. The
  stopped run had failures and is kept only for its first, complete repetition.
* Not measured: a thread pool around `from_url` for S3, cold DNS / TLS per request, `fsspec` / `s3://` access, other cycles
  or forecast hours, other regions.


## Parallel Parquet writing

`GribReader.to_parquet` (branch `parquet-write`) against the loop it replaces. Script: `benchmarks/parquet_write.py`
(`matrix`, one fresh process per run, median of 3, wall time of the whole export, peak RSS from `getrusage`), raw numbers in
`results/parquet_write.json`. Apple M2 Pro, 10 cores, pyarrow 20.0.0, an otherwise idle machine, outputs written to the local
disk and deleted after each run.

**What is measured.** These are the *whole files* with the `to_table` columns (message id columns, `Latitudes`,
`Longitudes`, `Values`, long format): HRRR is all 170 messages / 323.9 M rows (not the 26-message subset of the earlier
scenarios), GFS subset 123 MB, multi-grid 714 messages / 27.8 M rows, mixed types 52 messages / 50.6 M rows. "Baseline" is the
code this feature replaces: iterate the reader, build each message's table, `ParquetWriter.write_table` (zstd 3, pyarrow's
default encodings, one row group per message). Everything else uses `to_parquet` with its defaults (zstd, default level,
default encodings) unless named.

### Why one writer is the ceiling

* pyarrow 20 has no multi-threaded column encoding for the writer (`write_table` / `ParquetWriter` take no `use_threads`; the
  `use_threads` in `_parquet.pyx` is for reading). A single `ParquetWriter` is serial.
* Writing does release the GIL (4 simultaneous 300k-row `write_table` calls took 0.02 s against 0.06 s one after another), so
  separate writers in separate threads do scale.
* `single_file=True` decodes in parallel but still writes through one writer: it plateaus at the write time, whatever the
  number of workers (HRRR 26.2-26.7 s at 1 to 8 workers, from 33.5 s).

### Scaling (wall time, 1 / 2 / 4 / 8 workers)
**hrrr_f00.grib2** (baseline 33.47 s)

| Variant | 1 | 2 | 4 | 8 | Speedup at 8 | Output | Peak RSS at 8 |
|---|---|---|---|---|---|---|---|
| sequential loop + one ParquetWriter (before) | 33.47 s | | | | 1.0x | 4,987 MB | 437 MB |
| `to_parquet(single_file=True)` | 26.24 s | 26.31 s | 26.71 s | 26.26 s | 1.3x | 5,006 MB | 2,149 MB |
| `to_parquet` (file per worker) | 32.85 s | 16.67 s | 8.85 s | 5.53 s | 6.1x | 5,006 MB | 1,584 MB |
| `to_parquet(layout="normalized")` | 27.75 s | 14.12 s | 7.47 s | 4.64 s | 7.2x | 233 MB | 1,493 MB |

**gfs_subset.grib2** (baseline 15.72 s)

| Variant | 1 | 2 | 4 | 8 | Speedup at 8 | Output | Peak RSS at 8 |
|---|---|---|---|---|---|---|---|
| sequential loop + one ParquetWriter (before) | 15.72 s | | | | 1.0x | 248 MB | 253 MB |
| `to_parquet(single_file=True)` | 11.71 s | 11.66 s | 11.67 s | 11.69 s | 1.3x | 251 MB | 1,135 MB |
| `to_parquet` (file per worker) | 15.01 s | 7.96 s | 4.13 s | 2.56 s | 6.1x | 251 MB | 765 MB |
| `to_parquet(layout="normalized")` | 14.39 s | 7.43 s | 3.93 s | 2.47 s | 6.4x | 250 MB | 839 MB |

**multi_grid_mixed.grib2** (baseline 3.43 s)

| Variant | 1 | 2 | 4 | 8 | Speedup at 8 | Output | Peak RSS at 8 |
|---|---|---|---|---|---|---|---|
| sequential loop + one ParquetWriter (before) | 3.43 s | | | | 1.0x | 56 MB | 106 MB |
| `to_parquet(single_file=True)` | 2.64 s | 2.64 s | 2.65 s | 2.66 s | 1.3x | 56 MB | 167 MB |
| `to_parquet` (file per worker) | 3.27 s | 1.75 s | 1.02 s | 0.73 s | 4.7x | 56 MB | 183 MB |
| `to_parquet(layout="normalized")` | 3.14 s | 1.70 s | 0.99 s | 0.75 s | 4.6x | 54 MB | 199 MB |

**mixed_types.grib** (baseline 5.63 s)

| Variant | 1 | 2 | 4 | 8 | Speedup at 8 | Output | Peak RSS at 8 |
|---|---|---|---|---|---|---|---|
| sequential loop + one ParquetWriter (before) | 5.63 s | | | | 1.0x | 777 MB | 299 MB |
| `to_parquet(single_file=True)` | 5.32 s | 4.41 s | 4.40 s | 4.43 s | 1.3x | 785 MB | 1,462 MB |
| `to_parquet` (file per worker) | 5.44 s | 2.86 s | 1.65 s | 1.16 s | 4.8x | 785 MB | 1,415 MB |
| `to_parquet(layout="normalized")` | 4.80 s | 2.60 s | 1.59 s | 1.12 s | 5.0x | 79 MB | 1,406 MB |

### Options at 8 workers (wall time / output size)

| Variant (8 workers) | hrrr | gfs | multi_grid | mixed |
|---|---|---|---|---|
| par | 5.53 s / 5,006 MB | 2.56 s / 251 MB | 0.73 s / 56 MB | 1.16 s / 785 MB |
| par_bss | 4.94 s / 3,552 MB | 2.36 s / 621 MB | 0.69 s / 112 MB | 1.07 s / 544 MB |
| par_zstd1 | 5.50 s / 5,006 MB | 2.52 s / 251 MB | 0.74 s / 56 MB | 1.17 s / 785 MB |
| par_lz4 | 4.94 s / 5,516 MB | 2.50 s / 266 MB | 0.73 s / 65 MB | 1.09 s / 865 MB |
| par_snappy | 4.98 s / 5,501 MB | 2.49 s / 284 MB | 0.73 s / 67 MB | 1.06 s / 864 MB |
| par_f32 | 5.56 s / 5,006 MB | 2.51 s / 252 MB | 0.75 s / 58 MB | 1.18 s / 785 MB |
| part | 5.54 s / 5,006 MB | 2.52 s / 251 MB | 0.84 s / 57 MB | 1.19 s / 785 MB |
| single_bss | 23.18 s / 3,552 MB | 10.83 s / 621 MB | 2.29 s / 112 MB | 3.84 s / 544 MB |

* `par_bss` = `byte_stream_split=True`, `par_zstd1` = `compression_level=1`, `par_f32` = `float32=True`, `part` =
  `partition_by=["shortName","typeOfLevel","level"]` (one file per message), `single_bss` = one file with BSS.
* Differences of about 0.1 s on the small files and 0.05 s on HRRR between `par`, `par_zstd1`, `par_f32` and `part` are within the
  run-to-run spread of 3 repetitions; do not read anything into them.

### What the numbers say

* **File per worker scales; one file does not.** At 8 workers the speedup over the baseline is 6.1x on HRRR and GFS, 4.7-4.8x on
  the two smaller files. One file (`single_file=True`) gives 1.3x at every worker count, because decoding was only 20-25 % of the
  baseline (HRRR: 33.5 s baseline, about 26 s of it the write).
* **The scaling stops short of 8x** because the file is still read and split into messages in one thread (and a worker's
  first message pays for opening its file); we did not profile the remainder. HRRR 33.5 s to 5.5 s at 8 workers is 6.1x of an ideal 8x.
* **`byte_stream_split` is data dependent, so it stays off by default.** It cut HRRR from 5,006 to 3,552 MB (-29 %) and mixed from
  785 to 544 MB (-31 %) and was 8-11 % faster there, but made GFS 2.5x larger (251 to 621 MB) and multi-grid 2x larger (56 to
  112 MB): on regular grids the dictionary encoding of coordinates is far better.
* **Codecs.** lz4 and snappy are about 10 % faster on HRRR (4.9-5.0 s against 5.5 s) and 10 % larger on HRRR (5.5 GB against
  5.0 GB), 6-13 % larger on GFS and 16-20 % larger on multi-grid. zstd level 1 is the same size and speed as the default level.
  At 8 workers the export is limited by decoding and by the serial read, not by the codec.
* **float32 `Values` saves nothing here.** The sizes are the same (or 1-3 % larger) because the values of these files are
  quantised and already compress to a small part of the output; the coordinates are what take the space. It is kept as an opt-in
  because it can matter for other data, but it did not help in any of these files.
* **Normalized layout: much smaller on some files, faster at the same time.** HRRR: 233 MB against 5,006 MB (21x smaller;
  `Latitudes` and `Longitudes` were most of the long file), mixed types 79 against 785 MB (10x). GFS and multi-grid are no
  smaller (250 vs 251 MB, 54 vs 56 MB) because their coordinates already compress to almost nothing in the long layout.
  Time at 8 workers is the same or better than the long layout (HRRR 4.6 s against 5.5 s, the rest within 0.1 s): it writes much less. The price is a
  join on `grid_id` and `point` to get the long table.
* **Memory** is bounded by the in-flight messages (`prefetch`, default 2 x workers): 1.5 GB at 8 workers on HRRR against 0.4 GB for the baseline's single message.
  Peak RSS grows with the workers; use `prefetch` to limit it.

### Read-back check (`verify_parquet_write.py`)

The long dataset, the single file and the normalized dataset (joined back on `grid_id`/`point`) were compared message by message
(on `message_id`) with the message's own table: mixed types (52 messages, 50.6 M rows) and multi-grid (714 messages, 27.8 M rows)
all messages; HRRR (170 messages, 323.9 M rows) every 10th message (17) plus the total row count. All equal.

### Bug found while measuring

The first normalized run held every message's coordinate arrays (`combine_chunks` copies even a single chunk, which defeated the
buffer-address lookup), peaking at 6.6 GB on HRRR. Fixed in `_parquet.py` (the table above is the re-run after the fix).

### Caveats

* Single machine, local SSD, median of 3 (the individual runs are in the JSON).
* The baseline here includes building the identity columns of `to_table` for each message, as `to_parquet` does.
  A cross-tool benchmark that measured a GFS long-format run at 9.9 s sequential of which 7.4 s was the write, with a single
  writer plateau of 8.3 s and 3.9-4.5x for part files at 8 workers, is the same pattern with other absolute numbers. Here the
  baseline is 15.7 s with a single writer plateau of 11.7 s (1.3x) and part files at 6.1x. We did not establish why the figures
  differ; possible reasons are a different row selection or columns, a different compression setting or file layout of the part
  files, and the load on the machine (not checked). The qualitative result (a single writer plateaus at the write time, files per worker
  scale) agrees.
