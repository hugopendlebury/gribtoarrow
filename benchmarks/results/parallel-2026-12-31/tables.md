### A. Full decode to Parquet

**gfs**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 9.98 s / 392 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | |  |  |  | 2.22 s / 1043 MB / 5.5x |  | 0.54x |
| gribtoarrow `to_parquet`, a file per worker | | 4.12 s / 283 MB / 1.0x | 2.48 s / 383 MB / 1.8x | 1.66 s / 534 MB / 2.8x | 1.21 s / 865 MB / 4.4x | 3.41x | 0.98x |
| gribtoarrow `to_parquet(single_file=True)` | | 4.23 s / 281 MB / 1.0x | 2.46 s / 388 MB / 1.8x | 1.58 s / 559 MB / 2.9x | 1.19 s / 846 MB / 4.4x | 3.55x | 1.00x |
| eccodes-python, sequential | 10.22 s / 362 MB / 1.0x | | | | | | |
| eccodes-python, process pool -> parts -> merged 1 file | |  |  |  | 11.04 s / 2937 MB / 2.4x |  | 0.11x |
| eccodes-python, process pool, parts only (merge time subtracted) | |  |  |  | 2.84 s / 2937 MB / 2.4x |  | 0.42x |
| xarray + cfgrib, sequential | 11.22 s / 483 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | |  |  |  | 4.10 s / 1310 MB / 3.3x |  | 0.29x |

**hrrr**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 10.45 s / 593 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | |  |  |  | 2.82 s / 1790 MB / 4.5x |  | 0.57x |
| gribtoarrow `to_parquet`, a file per worker | | 4.76 s / 478 MB / 1.0x | 2.89 s / 720 MB / 1.7x | 1.97 s / 1134 MB / 2.6x | 1.62 s / 1853 MB / 3.9x | 2.94x | 1.00x |
| gribtoarrow `to_parquet(single_file=True)` | | 4.62 s / 537 MB / 1.0x | 2.78 s / 782 MB / 1.8x | 1.90 s / 1217 MB / 2.7x | 1.62 s / 2062 MB / 3.9x | 2.85x | 1.00x |
| eccodes-python, sequential | 13.33 s / 593 MB / 1.0x | | | | | | |
| eccodes-python, process pool -> parts -> merged 1 file | |  |  |  | 12.46 s / 4056 MB / 2.5x |  | 0.13x |
| eccodes-python, process pool, parts only (merge time subtracted) | |  |  |  | 3.97 s / 4056 MB / 2.5x |  | 0.41x |
| xarray + cfgrib, sequential | 29.22 s / 1581 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | | 31.48 s / 1843 MB / 1.0x | 26.81 s / 2126 MB / 1.2x | 24.82 s / 2575 MB / 1.3x | 24.03 s / 3398 MB / 1.4x | 1.31x | 0.07x |
| xarray + cfgrib + dask distributed, processes (part files) | | 32.64 s / 5196 MB / 1.0x | 29.26 s / 5392 MB / 1.2x | 27.02 s / 6633 MB / 1.4x | 28.05 s / 7763 MB / 1.7x | 1.16x | 0.06x |

**multi**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 6.45 s / 183 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | |  |  |  | 1.65 s / 325 MB / 5.1x |  | 0.84x |
| gribtoarrow `to_parquet`, a file per worker | | 2.77 s / 204 MB / 1.0x | 1.84 s / 233 MB / 1.6x | 1.38 s / 244 MB / 2.3x | 1.46 s / 284 MB / 2.8x | 1.89x | 1.00x |
| gribtoarrow `to_parquet(single_file=True)` | | 2.72 s / 202 MB / 1.1x | 1.77 s / 237 MB / 1.7x | 1.39 s / 254 MB / 2.4x | 1.47 s / 282 MB / 2.9x | 1.85x | 1.00x |
| eccodes-python, sequential | 6.62 s / 174 MB / 1.0x | | | | | | |
| eccodes-python, process pool -> parts -> merged 1 file | |  |  |  | 7.31 s / 1340 MB / 2.6x |  | 0.19x |
| eccodes-python, process pool, parts only (merge time subtracted) | |  |  |  | 2.35 s / 1340 MB / 2.6x |  | 0.59x |
| xarray + cfgrib, sequential | 27.81 s / 237 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | |  |  |  | 25.33 s / 442 MB / 1.3x |  | 0.05x |

**mixed**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 10.32 s / 456 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | |  |  |  | 2.43 s / 1780 MB / 5.1x |  | 0.60x |
| gribtoarrow `to_parquet`, a file per worker | | 4.67 s / 440 MB / 1.0x | 2.88 s / 720 MB / 1.7x | 1.92 s / 1122 MB / 2.6x | 1.48 s / 1852 MB / 4.0x | 3.15x | 0.98x |
| gribtoarrow `to_parquet(single_file=True)` | | 4.82 s / 439 MB / 1.0x | 2.88 s / 718 MB / 1.7x | 1.78 s / 1090 MB / 2.8x | 1.46 s / 1844 MB / 4.1x | 3.30x | 1.00x |
| eccodes-python, sequential | 13.26 s / 415 MB / 1.0x | | | | | | |
| eccodes-python, process pool -> parts -> merged 1 file | |  |  |  | 12.51 s / 3229 MB / 2.5x |  | 0.12x |
| eccodes-python, process pool, parts only (merge time subtracted) | |  |  |  | 3.90 s / 3229 MB / 2.5x |  | 0.37x |
| xarray + cfgrib, sequential | 122.74 s / 5784 MB / 0.9x (single run) | | | | | | |

### B. Nearest points, N = 100,000, all messages to Parquet

**gfs**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 6.95 s / 254 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | |  |  |  | 2.40 s / 593 MB / 3.5x |  | 1.00x |
| gribtoarrow `to_parquet`, a file per worker | | 6.84 s / 254 MB / 1.0x | 4.21 s / 300 MB / 1.6x | 2.95 s / 395 MB / 2.4x | 2.51 s / 605 MB / 3.5x | 2.73x | 0.95x |
| gribtoarrow `to_parquet(single_file=True)` | | 6.69 s / 254 MB / 1.0x | 4.22 s / 303 MB / 1.7x | 2.94 s / 403 MB / 2.5x | 2.47 s / 603 MB / 3.6x | 2.71x | 0.97x |
| xarray + cfgrib, sequential | 11.06 s / 1152 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | |  |  | 9.96 s / 418 MB / 1.1x | 9.82 s / 424 MB / 1.1x |  | 0.24x |

**hrrr**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 8.59 s / 413 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | |  |  |  | 2.57 s / 812 MB / 4.3x |  | 1.00x |
| gribtoarrow `to_parquet`, a file per worker | | 8.39 s / 433 MB / 1.0x | 4.97 s / 466 MB / 1.7x | 3.47 s / 638 MB / 2.7x | 2.64 s / 854 MB / 4.2x | 3.18x | 0.97x |
| gribtoarrow `to_parquet(single_file=True)` | | 8.18 s / 414 MB / 1.0x | 4.83 s / 489 MB / 1.8x | 3.23 s / 661 MB / 2.8x | 2.64 s / 884 MB / 4.3x | 3.10x | 0.97x |
| xarray + cfgrib, sequential | 44.59 s / 1705 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | |  |  |  | 51.47 s / 1706 MB / 1.0x |  | 0.05x |

**multi**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 10.87 s / 238 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | |  |  |  | 2.57 s / 531 MB / 5.4x |  | 1.00x |
| gribtoarrow `to_parquet`, a file per worker | | 10.53 s / 289 MB / 1.0x | 6.31 s / 325 MB / 1.8x | 3.70 s / 386 MB / 3.1x | 2.94 s / 587 MB / 4.5x | 3.58x | 0.87x |
| gribtoarrow `to_parquet(single_file=True)` | | 10.28 s / 289 MB / 1.0x | 6.09 s / 330 MB / 1.9x | 3.65 s / 390 MB / 3.2x | 2.88 s / 583 MB / 4.9x | 3.57x | 0.89x |
| xarray + cfgrib, sequential | 35.88 s / 735 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | |  |  |  | 36.04 s / 356 MB / 1.0x |  | 0.07x |

**mixed**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 2.19 s / 327 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | |  |  |  | 1.32 s / 724 MB / 1.9x |  | 1.00x |
| gribtoarrow `to_parquet`, a file per worker | | 2.17 s / 348 MB / 1.0x | 1.68 s / 409 MB / 1.3x | 1.43 s / 507 MB / 1.6x | 1.33 s / 738 MB / 2.0x | 1.64x | 1.00x |
| gribtoarrow `to_parquet(single_file=True)` | | 2.18 s / 362 MB / 1.0x | 1.63 s / 406 MB / 1.4x | 1.43 s / 504 MB / 1.6x | 1.33 s / 737 MB / 2.0x | 1.64x | 0.99x |
| xarray + cfgrib, sequential | 114.83 s / 6037 MB / 0.9x (single run) | | | | | | |
