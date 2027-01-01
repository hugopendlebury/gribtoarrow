### A. Full decode to Parquet

### B. Nearest points, N = 100,000, all messages to Parquet

**gfs**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 5.62 s / 223 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | | 5.59 s / 204 MB / 1.0x | 3.32 s / 256 MB / 1.7x | 2.18 s / 342 MB / 2.7x | 1.67 s / 500 MB / 4.1x | 3.35x | 0.73x |
| gribtoarrow `to_parquet`, a file per worker | | 2.44 s / 200 MB / 1.0x | 1.75 s / 232 MB / 1.4x | 1.34 s / 278 MB / 1.9x | 1.23 s / 368 MB / 2.4x | 1.99x | 1.00x |
| gribtoarrow `to_parquet(single_file=True)` | | 2.35 s / 204 MB / 1.0x | 1.68 s / 224 MB / 1.5x | 1.34 s / 271 MB / 1.9x | 1.23 s / 332 MB / 2.3x | 1.91x | 1.00x |
| xarray + cfgrib, sequential | 11.06 s / 1152 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | |  |  | 9.96 s / 418 MB / 1.1x | 9.82 s / 424 MB / 1.1x |  | 0.12x |

**hrrr**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 7.54 s / 419 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | | 7.51 s / 381 MB / 1.0x | 4.50 s / 459 MB / 1.7x | 2.95 s / 535 MB / 2.7x | 2.31 s / 686 MB / 4.1x | 3.26x | 0.72x |
| gribtoarrow `to_parquet`, a file per worker | | 3.15 s / 379 MB / 1.0x | 2.24 s / 407 MB / 1.4x | 1.81 s / 446 MB / 1.8x | 1.70 s / 510 MB / 2.2x | 1.86x | 0.98x |
| gribtoarrow `to_parquet(single_file=True)` | | 3.04 s / 379 MB / 1.0x | 2.22 s / 406 MB / 1.5x | 1.80 s / 446 MB / 1.8x | 1.66 s / 511 MB / 2.2x | 1.83x | 1.00x |
| xarray + cfgrib, sequential | 44.59 s / 1705 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | |  |  |  | 51.47 s / 1706 MB / 1.0x |  | 0.03x |

**multi**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 9.93 s / 235 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | | 10.08 s / 217 MB / 1.0x | 5.66 s / 270 MB / 1.9x | 3.26 s / 358 MB / 3.4x | 2.24 s / 533 MB / 5.8x | 4.49x | 0.69x |
| gribtoarrow `to_parquet`, a file per worker | | 3.08 s / 242 MB / 1.0x | 2.11 s / 264 MB / 1.6x | 1.66 s / 293 MB / 2.2x | 1.61 s / 356 MB / 2.7x | 1.91x | 0.95x |
| gribtoarrow `to_parquet(single_file=True)` | | 2.92 s / 248 MB / 1.1x | 2.02 s / 279 MB / 1.7x | 1.60 s / 294 MB / 2.3x | 1.54 s / 339 MB / 2.4x | 1.90x | 1.00x |
| xarray + cfgrib, sequential | 35.88 s / 735 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | |  |  |  | 36.04 s / 356 MB / 1.0x |  | 0.04x |

**mixed**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 2.04 s / 344 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | | 2.04 s / 334 MB / 1.0x | 1.61 s / 381 MB / 1.3x | 1.36 s / 478 MB / 1.6x | 1.31 s / 604 MB / 1.8x | 1.56x | 0.93x |
| gribtoarrow `to_parquet`, a file per worker | | 1.43 s / 337 MB / 1.0x | 1.29 s / 362 MB / 1.1x | 1.23 s / 386 MB / 1.2x | 1.22 s / 430 MB / 1.3x | 1.18x | 1.00x |
| gribtoarrow `to_parquet(single_file=True)` | | 1.43 s / 342 MB / 1.0x | 1.29 s / 353 MB / 1.1x | 1.23 s / 392 MB / 1.2x | 1.22 s / 421 MB / 1.2x | 1.17x | 1.00x |
| xarray + cfgrib, sequential | 114.83 s / 6037 MB / 0.9x (single run) | | | | | | |
