# Benchmark results: gribtoarrow vs eccodes-python vs xarray + cfgrib

All numbers are **warm cache** (files already in the OS page cache; no cold run - `purge` needs sudo). Median of 3 timed
runs after 1 warm-up, each run a fresh process (min-max in brackets). `single` marks configurations whose warm-up was
longer than 120 s and were not repeated. Reproduction steps: [README.md](README.md). Raw data: `results/20261206-021045.json`,
equivalence output `results/verify_*.json`, probes `results/probe.json`, file hashes `results/manifest.json`.

## Environment

| | |
|---|---|
| machine | Apple M2 Pro, 10 cores, 16 GB RAM, macOS 27.2.1 arm64, Python 3.12.6 |
| gribtoarrow | 0.2.0 (this repo, `main` at 318dd0e), built against libeccodes 2.41.0 |
| eccodes-python | 2.41.0 (pinned) |
| cfgrib / xarray / pandas / pyarrow / numpy / scipy | 0.9.15.1 / 2026.12.0 / 3.1.2 / 26.0.1 / 2.5.5 / 1.18.1 |
| **libeccodes actually loaded** | **2.41.0 for all three tools**: the worker processes of gribtoarrow, eccodes-python and cfgrib all map the same `<prefix>/lib/libeccodes.dylib` (checked with `lsof`, stored in every result); `eccodes.codes_get_api_version()` = 2.41.0 for eccodes-python and cfgrib. cfgrib has no backend of its own; it uses eccodes-python. Without `ECCODES_DIR` + `ECCODES_PYTHON_USE_FINDLIBS=1`, eccodes-python picked up a different system libeccodes (2.32.1) on this machine, so the pointing is not optional. |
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

## Equivalence results (`verify.py`)

Message identity: gribtoarrow and eccodes-python are compared message for message (file index). cfgrib has no index, so
its messages are mapped back from the hypercubes via the `GRIB_*` attributes and joined on
(edition, grid, shortName, paramId, typeOfLevel, level, step). Grid points are joined on coordinates (longitudes
normalised to -180..180), values compared bit-wise (float64 `.view(int64)`); cfgrib was opened with `values_dtype=float64`,
so no float32 tolerance was needed anywhere. cfgrib did not flip or reorder any grid.

| scenario / dataset | gribtoarrow vs eccodes-python | xarray + cfgrib vs eccodes-python |
|---|---|---|
| metadata, all 4 datasets | all fields incl. valid time identical for every message (154/170/714/52) | cfgrib recovers 149/158/699/67 "messages" (see dropped list); valid time equal for every matched key |
| decode GFS | 51,912,000 coordinates and values compared, **all bit identical**, 0 missing | 50,873,760 compared, all bit identical; 1 message dropped |
| decode HRRR | 49,533,666 compared, all bit identical | 49,533,666 compared, all bit identical |
| decode multi (GRIB1+GRIB2, 5 grids) | 27,811,770 compared, all bit identical (GRIB1 negative-lon grids included) | 27,292,755 compared, all bit identical; 15 messages dropped |
| decode mixed | 50,557,468 compared, all bit identical | 50,557,468 compared, all bit identical; plus 15 invented all-NaN messages |
| filtered | identical for all 4 datasets | identical for all 4 datasets |
| points GFS N=10/1000/100k | gribtoarrow == eccodes-python for every (message, location): same grid point 15,400,000/15,400,000 at N=100k (21,868 equal-distance ties at the poles resolved identically, 0 wrong), values bit identical, null/NaN aligned | see "xarray nearest" below |
| points multi N=10/1k/100k | gribtoarrow == eccodes-python (index reuse) for all 29,180,732 rows at 100k; naive eccodes (3 messages only) identical; **3 values differ** (gribtoarrow nulls a genuine 9999.0, Issues 3) | 27,955,242 rows compared at 100k, same point except 2,880 degree-space nearest differences (<= 10 m excess) |
| points HRRR | gribtoarrow **cannot run** (Issue 1); eccodes-python naive (3 msgs) == reuse (170 msgs) == brute force | xarray + cKDTree: 15,100,000 rows at 100k, same point for all, values bit identical (bitmap NaN aligned: 14,775,850 non-missing compared) |

For every tool and every (message, location) the nearest point was also compared with a **brute-force nearest** (cKDTree
over unit-sphere xyz built from that message's own lat/lon arrays, tie = equal haversine distance within 1e-9 km), the
reported distance with an independent haversine, and the value with the decoded value at the chosen grid point:

* gribtoarrow and eccodes-python: 0 wrong nearest points in every scenario; ties (all at the poles, where the 1440 points of a
  row are one place) 462/154,000 at N=1000 and 21,868/15.4 M at N=100k, always resolved identically by both.
* Reported distances agree with the independent haversine for **every row** within 1e-6 km (1 mm), once the **message's
  own earth radius is used**: eccodes reports distances on 6371.229 km for these GRIB2 messages but **6367.47 km for
  GRIB1** (0.9994 x), so GRIB1 and GRIB2 distances of the same place differ by 0.06 % (up to 10 m at 17 km).
* **xarray nearest** (`.sel(method="nearest")` in 0..360, `cKDTree` for HRRR): GFS N=100k: of 14.4 M rows in the 144 unambiguous messages (the 5 ambiguous `tp` keys are excluded), 4,896 are a
  wrong nearest point (seam: locations with lon in (359.875, 360) = (-0.125, 0) snap to 359.75 instead of 0.0, up to 18 km
  further than the real nearest; plus a handful where nearest-in-degrees is not nearest-on-the-sphere, <= 10 m excess) and
  21,456 are pole ties. Everything else is the same grid point with bit identical values. On HRRR the KD-tree approach is
  exact. These are limitations of `sel(method="nearest")`, not of cfgrib decoding.

### Messages cfgrib drops / refuses / invents

| file | messages in file | in cfgrib cubes | which |
|---|---|---|---|
| GFS | 154 | 149 | 5 x `tp` (APCP): every step >= 3 h has two accumulation messages with the same endStep (e.g. `6-12` and `0-12`); cfgrib keeps one |
| HRRR | 170 | 158 | 12 messages: 10 `unknown` (paramId 0, GRIB2 local parameters: atmosphere x3 of 4, surface x3 of 5, pressureFromGroundLayer, heightAboveGround 10 m, nominalTop, heightAboveGroundLayer) and `vucsh`/`vvcsh` (heightAboveGroundLayer, two layers with the same level key). cfgrib keeps one of each colliding group. Also renames: `4lftx` -> `lftx4`, `2t` -> `t2m`, and for `hail`/`wz` on sigma levels cfgrib's level coordinate is the scaled value (0.1, 0.5) while eccodes' `level` key is the integer (0, 1); matched on the remaining key |
| multi | 714 | 699 | 15 x `tp` (3 grids x 5 steps, all GRIB2) |
| mixed | 52 | 67 | none dropped, but **15 invented all-NaN slices**: cfgrib builds full (level x step) hypercubes, so level/step combinations that are not in the file appear as NaN messages |

cfgrib silently keeps one message of an ambiguous group and logs nothing at default level; it merged GRIB1 and GRIB2
messages into separate datasets by edition/grid correctly (19 datasets for `multi_grid_mixed`). On the mixed regular_ll +
Lambert file `open_datasets` needed ~110 s and 5 GB peak RSS (vs 0.5 s / 128 MB for the other two tools).

## Timings



#### Metadata scan

| dataset | tool | wall s median (min-max) | decode/build s | parquet write s | open/scan s | peak RSS MB | rows | Parquet MB | messages |
|---|---|---|---|---|---|---|---|---|---|
| gfs | gribtoarrow | 0.59 (0.58-0.59) | | | 0.26 | 127 | | | 154 |
| gfs | eccodes-python (naive) | 0.57 (0.57-0.59) | | | 0.25 | 124 | | | 154 |
| gfs | xarray + cfgrib | 1.86 (1.86-1.87) | | | 1.48 | 191 | | | 149 |
| hrrr | gribtoarrow | 0.78 (0.78-0.79) | | | 0.45 | 161 | | | 170 |
| hrrr | eccodes-python (naive) | 0.79 (0.76-0.79) | | | 0.45 | 152 | | | 170 |
| hrrr | xarray + cfgrib | 18.98 (18.93-18.99) | | | 18.58 | 1098 | | | 158 |
| multi | gribtoarrow | 0.86 (0.86-0.88) | | | 0.54 | 126 | | | 714 |
| multi | eccodes-python (naive) | 0.87 (0.87-0.87) | | | 0.53 | 125 | | | 714 |
| multi | xarray + cfgrib | 20.81 (20.71-20.98) | | | 20.42 | 172 | | | 699 |
| mixed | gribtoarrow | 0.50 (0.49-0.50) | | | 0.17 | 128 | | | 52 |
| mixed | eccodes-python (naive) | 0.51 (0.49-0.51) | | | 0.17 | 127 | | | 52 |
| mixed | xarray + cfgrib | 111 (111-112) | | | 110.63 | 5043 | | | 67 |

#### Full decode to long-format Parquet

| dataset | tool | wall s median (min-max) | decode/build s | parquet write s | open/scan s | peak RSS MB | rows | Parquet MB | messages |
|---|---|---|---|---|---|---|---|---|---|
| gfs | gribtoarrow | 9.92 (9.92-9.95) | 2.26 | 7.38 |  | 377 | 51912000 | 88.1 | 50 |
| gfs | eccodes-python (naive) | 11.06 (10.18-12.41) | 2.73 | 8.00 |  | 366 | 51912000 | 88.1 | 50 |
| gfs | xarray + cfgrib | 10.86 (10.84-10.87) | 2.01 | 6.96 | 1.48 | 485 | 50873760 | 87.6 | 49 |
| hrrr | gribtoarrow | 11.38 (11.38-11.39) | 3.65 | 7.43 |  | 634 | 49533666 | 784.2 | 26 |
| hrrr | eccodes-python (naive) | 13.52 (13.37-13.73) | 5.37 | 7.85 |  | 594 | 49533666 | 784.2 | 26 |
| hrrr | xarray + cfgrib | 28.24 (28.18-28.29) | 1.91 | 7.20 | 18.62 | 1582 | 49533666 | 784.1 | 26 |
| multi | gribtoarrow | 6.29 (6.28-6.30) | 1.51 | 4.37 |  | 177 | 27811770 | 58.3 | 714 |
| multi | eccodes-python (naive) | 6.57 (6.54-6.57) | 1.67 | 4.49 |  | 176 | 27811770 | 58.3 | 714 |
| multi | xarray + cfgrib | 26.81 (26.75-26.92) | 1.80 | 4.15 | 20.45 | 233 | 27292755 | 57.8 | 699 |
| mixed | gribtoarrow | 11.56 (11.54-11.57) | 3.46 | 7.82 |  | 450 | 50557468 | 786.2 | 52 |
| mixed | eccodes-python (naive) | 13.36 (13.19-14.20) | 5.12 | 8.00 |  | 418 | 50557468 | 786.2 | 52 |
| mixed | xarray + cfgrib | 120 | 2.05 | 7.83 | 109.97 | 5208 | 51148123 | 786.2 | 67 |

#### Filtered subset (2 m temperature) to Parquet

| dataset | tool | wall s median (min-max) | decode/build s | parquet write s | open/scan s | peak RSS MB | rows | Parquet MB | messages |
|---|---|---|---|---|---|---|---|---|---|
| gfs | gribtoarrow | 1.71 (1.70-1.71) | 0.53 | 0.91 |  | 373 | 6229440 | 11.1 | 6 |
| gfs | eccodes-python (naive) | 1.78 (1.78-1.82) | 0.56 | 0.95 |  | 362 | 6229440 | 11.1 | 6 |
| gfs | xarray + cfgrib | 3.01 (3.00-3.02) | 0.25 | 0.88 | 1.48 | 458 | 6229440 | 11.1 | 6 |
| hrrr | gribtoarrow | 1.09 (1.08-1.10) | 0.52 | 0.29 |  | 442 | 1905141 | 30.2 | 1 |
| hrrr | eccodes-python (naive) | 1.18 (1.15-1.18) | 0.60 | 0.30 |  | 406 | 1905141 | 30.2 | 1 |
| hrrr | xarray + cfgrib | 19.37 (19.33-19.41) | 0.09 | 0.28 | 18.61 | 1357 | 1905141 | 30.2 | 1 |
| multi | gribtoarrow | 1.02 (1.01-1.02) | 0.46 | 0.19 |  | 147 | 1185966 | 2.4 | 30 |
| multi | eccodes-python (naive) | 1.01 (1.00-1.06) | 0.45 | 0.19 |  | 145 | 1185966 | 2.4 | 30 |
| multi | xarray + cfgrib | 21.15 (20.99-21.15) | 0.08 | 0.18 | 20.48 | 203 | 1185966 | 2.4 | 30 |
| mixed | gribtoarrow | 0.93 (0.93-0.94) | 0.39 | 0.31 |  | 391 | 1944518 | 30.3 | 2 |
| mixed | eccodes-python (naive) | 1.01 (1.01-1.01) | 0.47 | 0.31 |  | 361 | 1944518 | 30.3 | 2 |
| mixed | xarray + cfgrib | 111 (111-112) | 0.08 | 0.30 | 110.43 | 5482 | 1944518 | 30.3 | 2 |

#### Point extraction (nearest grid point for N locations, all messages)

`extract` = time inside the timed loop excluding Parquet output (xarray: includes cfgrib open in `setup`); wall = whole process. `*` = capped with max_messages (naive eccodes) - extrapolation in the last column; `single` = one run only (too slow to repeat).

| dataset | N | tool | wall s | extract s | setup s | write s | peak RSS MB | messages | rows | est. full-file wall s |
|---|---|---|---|---|---|---|---|---|---|---|
| gfs | 10 | gribtoarrow | 1.73 (1.73-1.76) | 1.35 | 0.11 | 0.04 | 149 | 154 | 1540 |  |
| gfs | 10 | eccodes-python (naive) | 11.37 (10.84-11.38) | 11.10 |  | 0.05 | 146 | 154 | 1540 |  |
| gfs | 10 | eccodes-python (index reuse) | 1.68 (1.67-1.68) | 1.43 |  | 0.04 | 144 | 154 | 1540 |  |
| gfs | 10 | xarray + cfgrib | 3.62 (3.59-3.63) | 1.69 | 1.49 | 0.04 | 489 | 149 | 1490 |  |
| gfs | 1000 | gribtoarrow | 7.98 (7.93-8.01) | 7.54 | 0.11 | 0.10 | 151 | 154 | 154000 |  |
| gfs | 1000 | eccodes-python (naive)* | 13.30 (13.26-13.31) | 13.09 |  | 0.00 | 141 | 2 | 2000 | 1008 |
| gfs | 1000 | eccodes-python (index reuse) | 8.22 (8.19-8.29) | 7.89 |  | 0.10 | 146 | 154 | 154000 |  |
| gfs | 1000 | xarray + cfgrib | 3.66 (3.66-3.68) | 1.72 | 1.47 | 0.09 | 493 | 149 | 149000 |  |
| gfs | 100000 | gribtoarrow single | 621 | 617.43 | 0.12 | 3.41 | 224 | 154 | 15400000 |  |
| gfs | 100000 | eccodes-python (index reuse) single | 620 | 616.61 |  | 3.51 | 224 | 154 | 15400000 |  |
| gfs | 100000 | xarray + cfgrib | 10.76 (10.73-10.81) | 5.66 | 1.47 | 3.24 | 1154 | 149 | 14900000 |  |
| hrrr | 10 | gribtoarrow | FAILED/TIMEOUT | | | | | | | |
| hrrr | 10 | eccodes-python (naive)* | 10.43 (10.43-10.49) | 10.21 |  | 0.00 | 284 | 3 | 30 | 579 |
| hrrr | 10 | eccodes-python (index reuse) | 5.67 (5.65-5.72) | 5.40 |  | 0.05 | 304 | 170 | 1700 |  |
| hrrr | 10 | xarray + cfgrib | 22.13 (22.12-22.13) | 3.16 | 18.51 | 0.05 | 1383 | 158 | 1580 |  |
| hrrr | 1000 | gribtoarrow | FAILED/TIMEOUT | | | | | | | |
| hrrr | 1000 | eccodes-python (index reuse) single | 317 | 316.36 |  | 0.10 | 303 | 170 | 170000 |  |
| hrrr | 1000 | xarray + cfgrib | 22.44 (22.38-22.45) | 3.38 | 18.56 | 0.10 | 1392 | 158 | 158000 |  |
| hrrr | 100000 | xarray + cfgrib | 42.95 (42.90-42.98) | 19.66 | 18.57 | 4.25 | 1699 | 158 | 15800000 |  |
| multi | 10 | gribtoarrow | 1.32 (1.31-1.34) | 0.81 | 0.11 | 0.16 | 147 | 714 | 4032 |  |
| multi | 10 | eccodes-python (naive) | 1.27 (1.26-1.28) | 0.88 |  | 0.17 | 143 | 714 | 4032 |  |
| multi | 10 | eccodes-python (index reuse) | 1.18 (1.17-1.18) | 0.80 |  | 0.17 | 144 | 714 | 4032 |  |
| multi | 10 | xarray + cfgrib | 21.37 (21.33-21.41) | 0.49 | 20.34 | 0.16 | 217 | 699 | 3942 |  |
| multi | 1000 | gribtoarrow | 1.46 (1.45-1.47) | 0.84 | 0.11 | 0.27 | 147 | 714 | 295820 |  |
| multi | 1000 | eccodes-python (naive) | 3.46 (3.46-4.01) | 2.96 |  | 0.29 | 144 | 714 | 295820 |  |
| multi | 1000 | eccodes-python (index reuse) | 1.37 (1.35-1.37) | 0.85 |  | 0.29 | 144 | 714 | 295820 |  |
| multi | 1000 | xarray + cfgrib | 21.54 (21.49-21.61) | 0.56 | 20.34 | 0.27 | 224 | 699 | 289615 |  |
| multi | 100000 | gribtoarrow | 10.62 (10.61-10.63) | 3.20 | 0.12 | 7.06 | 216 | 714 | 29180732 |  |
| multi | 100000 | eccodes-python (naive)* | 1.73 (1.72-1.73) | 1.48 |  | 0.03 | 185 | 3 | 122549 | 353 |
| multi | 100000 | eccodes-python (index reuse) | 12.91 (12.91-12.92) | 5.31 |  | 7.38 | 226 | 714 | 29180732 |  |
| multi | 100000 | xarray + cfgrib | 34.69 (34.62-34.74) | 7.15 | 20.35 | 6.76 | 712 | 699 | 28567987 |  |
| mixed | 10 | gribtoarrow | FAILED/TIMEOUT | | | | | | | |
| mixed | 10 | eccodes-python (naive) | 89.03 (88.41-89.21) | 88.79 |  | 0.02 | 275 | 52 | 260 |  |
| mixed | 10 | eccodes-python (index reuse) | 4.22 (4.21-4.22) | 3.99 |  | 0.01 | 274 | 52 | 260 |  |
| mixed | 10 | xarray + cfgrib | 112 (111-112) | 1.14 | 110.41 | 0.01 | 5087 | 67 | 260 |  |

#### Cache effect (per-message time, N locations; gribtoarrow vs eccodes-python)

| dataset | N | tool | first message s | median of later messages s | max later s | total s (messages timed) |
|---|---|---|---|---|---|---|
| gfs | 1000 | eccodes-python (naive) | 6.640 | 6.3527 | 6.361 | 19.3 (3) |
| gfs | 1000 | eccodes-python (index reuse) | 6.607 | 0.0073 | 0.008 | 7.7 (154) |
| gfs | 1000 | gribtoarrow | 6.417 | 0.0077 | 0.008 | 7.6 (154) |
| hrrr | 10 | eccodes-python (naive) | 3.519 | 3.3408 | 3.430 | 10.2 (3) |
| hrrr | 10 | eccodes-python (index reuse) | 3.524 | 0.0104 | 0.199 | 5.4 (170) |
| multi | 1000 | eccodes-python (naive) | 0.269 | 0.0056 | 0.006 | 0.3 (3) |
| multi | 1000 | eccodes-python (index reuse) | 0.269 | 0.0009 | 0.013 | 0.8 (714) |
| multi | 1000 | gribtoarrow | 0.116 | 0.0012 | 0.012 | 0.8 (714) |

Charts: `results/time_scenarios.png` (scan / decode / filtered, log scale), `results/time_points.png` (point extraction vs N),
`results/peak_rss.png`, `results/cache_effect.png` (time per message).

![scenarios](results/time_scenarios.png)
![points](results/time_points.png)
![rss](results/peak_rss.png)
![cache](results/cache_effect.png)

### What the numbers say

* **Scan, decode to Parquet, filtered subset:** gribtoarrow and eccodes-python are within a few percent of each other in
  wall time (GFS decode 9.9 vs 11.1 s, HRRR 11.4 vs 13.5 s); gribtoarrow's decode/table-build phase is 15-30 % faster
  (GFS 2.3 vs 2.7 s, HRRR 3.7 vs 5.4 s) but the Parquet write (7.4-8 s of ~10 s, identical for all tools) dominates. Both
  have a flat ~125-150 MB RSS for scans and ~0.4-0.6 GB for decodes (one message at a time).
* **xarray + cfgrib** pays for indexing/hypercube building before any value is read: 1.5 s (GFS), 18.6 s (HRRR), 20 s
  (multi, 714 messages / 19 datasets), 110 s and 5 GB (mixed grids), against 0.2-0.5 s for the others. A filtered "2 m
  temperature" query takes 19 s on HRRR (1 message) with cfgrib, 1.1 s with the other two. Once opened, its per-slice
  build (`to_dataframe`) is as fast as the others and the Parquet output is byte-size equivalent.
* **Point extraction is dominated by eccodes' nearest search**, which is brute force: about 6.4 ms per location on a GFS
  message and 315 ms per location on an HRRR message (O(locations x grid points)). gribtoarrow's cache means this is paid
  once per distinct grid: GFS N=1000, first message 6.4 s, the following 153 messages 7.7 ms each (decode of the values
  array), 8.0 s in total versus ~1,008 s extrapolated for the naive per-message search (2 messages measured) - 126x. That
  is exactly what hand-written index reuse in eccodes-python gives (7.8-8.2 s), i.e. the cache is correct and effective,
  but there is no speed advantage over a reuse-aware eccodes-python script.
* At large N the vectorised xarray path wins by a wide margin on big grids: GFS N=100k gribtoarrow **621 s** (single run)
  = eccodes-python with reuse (620 s) vs xarray 10.8 s (58x), and HRRR N=1000 eccodes-python 317 s vs xarray 22 s; xarray's
  peak RSS is 1.15 GB vs 0.22 GB (it materialises each hypercube). At N=10 gribtoarrow is 2x faster than xarray (1.7 vs
  3.6 s on GFS; on small grids, the many-grid file, 1.3 s vs 21 s at N=10 and 10.6 s vs 34.7 s at N=100k) because cfgrib's
  open cost dominates. The crossover on a 1 M point grid is somewhere between N=1000 and N=100k.
* HRRR / mixed point extraction with gribtoarrow is **not possible** (Issue 1), and naive eccodes-python is only
  measurable on 3 messages (10 locations: 3.4 s per message, ~580 s for the file).

## Multi-grid / mixed-edition files

`multi_grid_mixed.grib2`: 714 messages, five distinct grids (EU 0.25 deg 233x169, US 0.25 deg 301x181, EU 0.5 deg 117x85,
each as GRIB2; EU and US 0.25 deg also as GRIB1, lon -13..45 and -130..-55), interleaved per source message. Location sets
(seeded): N = 10/1,000/100,000; the first 26 are hand placed (exactly on the EU/US box edges and corners, 0.01 deg outside
them, on the 0 meridian seam, outside both boxes), the rest are ~40 % inside the EU box only, ~40 % inside the US box only,
~20 % uniform on the globe (mostly inside neither).

**Membership rule** (documented in `common.in_grid_mask`, identical to gribtoarrow's station filtering): a location is in
a regular_ll message's grid if lat is within [min, max] of first/last point latitudes (inclusive) and its longitude
(normalised to -180..180) lies on the eastward interval from the first to the last point's longitude (mod 360, inclusive),
unless the grid is global. eccodes-python: nearest is called only for in-grid locations of each message; for an out-of-grid
point `codes_grib_find_nearest` **raises `OutOfAreaError`** ("The point is out of the grid area") rather than returning
garbage (probe: EU message, -60N 100E). xarray: cfgrib splits the file into one dataset per grid/edition (19 datasets,
15 of the 714 messages lost); the benchmark code does nearest per cube only for in-grid locations and shifts each location's
longitude into the cube's own convention (cfgrib keeps -13..45 for the EU grid, 230..305 for the US GRIB2 grid, -130..-55 for
GRIB1).

| check (`verify_multi_points_*`) | result |
|---|---|
| set of locations returned per message vs the membership rule | gribtoarrow: **0 missing, 0 extra over all 714 messages at N=10, 1,000 and 100,000** (incl. exact-edge locations inside and 0.01 deg outside ones excluded). eccodes-python / xarray: identical by construction |
| nearest point vs brute force on the message's own lat/lon arrays (GRIB1 and GRIB2 messages of the same region both) | gribtoarrow 29,180,732 rows at N=100k: **same point 29,180,732, ties 0, wrong 0**; eccodes-python index reuse same; naive eccodes (first 3 messages, 122,549 rows) same; xarray: 27,955,242 rows, 2,880 differ (degree-space nearest vs great-circle, excess <= 10 m), 0 ties, 0 off-grid |
| GRIB1 negative longitudes (US 0.25, lon -130..-55) | no wrong nearest point, no distance error: the old eccodes negative-longitude nearest bug does not occur in 2.41.0 |
| reported distance vs independent haversine | all rows within 1e-6 km using each message's own radius (GRIB1: 6367.47 km, GRIB2: 6371.229 km) |
| values | gribtoarrow == eccodes-python bit for bit at every chosen point except 3 (Issue 3); xarray bit identical |
| decode (all 714 messages, 27.8 M rows) | gribtoarrow == eccodes-python bit identical for all rows; cfgrib bit identical for the 699 messages it exposes |

**gribtoarrow's grid cache across editions** (probe, `results/probe.json`): the cache key includes the edition, so the
GRIB1 and GRIB2 messages of the same area do **not** share an entry: over the first 240 messages five cache entries exist,
one per (edition, Ni x Nj): GRIB2 233x169, 301x181, 117x85 and GRIB1 233x169, 301x181; every later message with the same
(edition, grid) re-uses its entry (one id each). Results were verified correct either way (above). The cost of not sharing
is small here (N=1000: first message of a grid 0.12 s, later messages 1.2 ms median); with a 1 M point grid it would be one
extra 6 s search per N=1000 per edition. Cache effect (`Cache effect` table): multi N=1000, gribtoarrow 0.8 s for all 714
messages (first message of a grid 0.12 s, later ones 1.2 ms median); naive eccodes-python (full run, 3.46 s) pays ~5 ms
per message because these grids are small (30-54 k points) and only the ~300 in-grid locations are searched.

Timings on the multi-grid file (N, wall s): N=10 gribtoarrow 1.32, eccodes naive 1.27, reuse 1.18, xarray 21.4; N=1000 1.46 /
3.46 / 1.37 / 21.5; N=100k 10.6 / (353 extrapolated from 3 messages) / 12.9 / 34.7. Decode 6.3 / 6.6 / - / 26.8 s;
metadata 0.86 / 0.87 / - / 20.8 s.

Messages cfgrib drops or invents in these files: the 15 `tp` messages listed above (multi), and in `mixed_types.grib` 15
phantom all-NaN slices (zero dropped). cfgrib refused nothing outright, but a user who counts messages by looking at the
datasets would see 699 instead of 714 (multi) and 67 instead of 52 (mixed).

## Issues found in gribtoarrow

None of these were fixed (out of scope); they are reproduced with the data produced by `fetch_data.py` / `make_derived.py`.

1. **`getDataWithLocations()` raises on Lambert (HRRR) grids.** `GribMessage::getLatitudeOfLastPoint` reads the key
   `latitudeOfLastGridPointInDegrees`, which is not defined for `gridType=lambert`; the fallback in `getDoubleParameter`
   (error -10) throws.

   ```python
   import pyarrow as pa
   from gribtoarrow import GribReader
   r = GribReader("benchmarks/data/hrrr_f00.grib2").withLocations(pa.table({"lat": [40.0], "lon": [-100.0]}))
   next(iter(r)).getDataWithLocations()
   # GribException: Error calling codes_get_long got error code -10 Whilst trying to get key
   #   latitudeOfLastGridPointInDegrees in message id 0 ...
   ```
   Consequence: the non-regular-grid nearest path cannot be benchmarked (HRRR and the Lambert half of `mixed_types.grib` fail
   for every N). `getData()` works on the same file. (Even `withEnabledStationFiltering(False)` still builds the grid area first.)

2. **Nearest-point search is O(locations x grid points) (performance).** `getLocationData` calls
   `codes_grib_nearest_find_multiple`, which scans the whole grid for every location: ~6.4 ms per location on a 1.04 M point
   GFS message, 315 ms on an HRRR message (measured with plain eccodes-python on the same message). The cache amortises it
   across messages but the first message of every distinct grid pays it in full: N=100,000 on GFS takes 621 s (xarray
   `sel`: 10.8 s total). For regular_ll grids the index can be computed arithmetically, for others a KD-tree (the benchmark's
   cKDTree over 1.9 M HRRR points answers 100,000 locations in about 20 s including everything else).
   ```python
   rng = np.random.default_rng(0)
   loc = pa.table({"lat": rng.uniform(-90, 90, 1000), "lon": rng.uniform(-180, 180, 1000)})
   m = next(iter(GribReader("benchmarks/data/gfs_subset.grib2").withLocations(loc)))
   m.getDataWithLocations()          # ~6.4 s for the first message; ~8 ms for the next ones
   ```

3. **`getDataWithLocations()` turns a genuine value of exactly 9999.0 into null; `getData()` keeps it.** The nearest path calls
   `addDoublesWithMissing(values, missingValue)` unconditionally (missingValue defaults to 9999), while eccodes only returns
   the missing value where the message has a bitmap (`bitmapPresent`), and `getData()` / cfgrib keep the value. Repro
   (`probe.py`): message 240 of `multi_grid_mixed.grib2` (GRIB1 `gh` 250 hPa, step 6 h, no bitmap) has 9999.0 at grid
   index 4617 (67.25N 34.5E): `getData()["Values"][4617]` is 9999.0, `getDataWithLocations()["value"][0]` for a location at
   that point is null. Found as 3 mismatches out of 29 M rows at N=100k. A real-world trigger needs a field that can equal
   9999.0 (here a geopotential height of exactly 9999 m).

4. **`tryGetKey` returns a `str` for the integer 0.** `tryGetKey("level")` is `250` (int) for a 250 hPa message but `'0'`
   (str) for mean sea level / surface messages (level 0), because of the `longResult == 0` branch that probes for a string
   representation. Callers must `int()` the result; `pa.Table.from_pylist` over mixed rows fails, which is how it was found.

5. **Locations in 0..360 are silently dropped on regional grids.** With station filtering on (default), the area test is
   done with -180..180 longitudes, so the same place given as lon=-100 and lon=260 returns the row for -100 only on both the
   GRIB2 (stored 230..305) and GRIB1 US messages (probe, `results/probe.json`); there is no error or warning.
   gribtoarrow's output longitudes (`getData`) are raw (0..360 for GFS/HRRR GRIB2, -13..45 for the EU crop), so a user working
   from `getData()` output is likely to hit this.

No wrong values, no wrong nearest points, no crashes (other than 1) and no memory growth were seen in the equivalence runs:
gribtoarrow and eccodes-python are bit identical on ~180 M decoded values and ~45 M nearest-point rows (apart from issue 3).

## Caveats

* One machine (M2 Pro 16 GB, shared with other applications), warm cache only. While the `mixed_types` and `multi` xarray
  configurations ran the machine was swapping (4.9 GB swap in use; cfgrib needs 5 GB there), so those xarray timings are
  probably pessimistic.
* Slow configurations were run once (`single`), naive eccodes-python nearest search was capped with `--max-messages` and
  extrapolated per message (flagged `*`); the HRRR and mixed point extraction with gribtoarrow failed (Issue 1);
  xarray was not capped (100k HRRR finished in 43 s).
* The HRRR decode benchmark uses a 26-message subset (49.5 M rows) and GFS the step <= 3 h half (51.9 M rows), not the
  complete files, to keep the long-format table at a size every tool can write.
* The eccodes-python tool's missing-value rule was corrected after the first full run (a value equal to `missingValue` is
  only missing where the message has a bitmap). All its entries were re-run except the two slow ones (GFS N=100k reuse, HRRR
  N=1000 reuse), whose outputs were verified bit identical afterwards (neither file has such values).
* xarray distances are computed by the benchmark (haversine, 6371.229 km), cfgrib does not provide them; `sel(nearest)` is
  evaluated in 0..360 as the task asked and its seam error is a property of that method.
* Optional dataset 3 (ensemble / several cycles) was not run. float32 cfgrib output was not measured (float64 used).
