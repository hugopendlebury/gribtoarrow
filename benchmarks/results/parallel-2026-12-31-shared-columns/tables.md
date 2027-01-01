### A. Full decode to Parquet

**gfs**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 10.21 s / 392 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | | 10.20 s / 304 MB / 1.0x | 5.52 s / 414 MB / 1.9x | 3.18 s / 632 MB / 3.3x | 2.20 s / 1035 MB / 5.6x | 4.63x | 0.48x |
| gribtoarrow `to_parquet`, a file per worker | | 3.04 s / 280 MB / 1.0x | 1.84 s / 400 MB / 1.7x | 1.28 s / 559 MB / 2.6x | 1.05 s / 890 MB / 3.7x | 2.89x | 1.00x |
| gribtoarrow `to_parquet(single_file=True)` | | 3.03 s / 282 MB / 1.0x | 1.85 s / 388 MB / 1.7x | 1.29 s / 579 MB / 2.5x | 1.05 s / 890 MB / 3.7x | 2.88x | 1.00x |
| eccodes-python, sequential | 10.22 s / 362 MB / 1.0x | | | | | | |
| eccodes-python, process pool -> parts -> merged 1 file | |  |  |  | 11.04 s / 2937 MB / 2.4x |  | 0.10x |
| eccodes-python, process pool, parts only (merge time subtracted) | |  |  |  | 2.84 s / 2937 MB / 2.4x |  | 0.37x |
| xarray + cfgrib, sequential | 11.22 s / 483 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | |  |  |  | 4.10 s / 1310 MB / 3.3x |  | 0.26x |

**hrrr**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 10.47 s / 592 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | | 10.40 s / 489 MB / 1.0x | 6.24 s / 697 MB / 1.7x | 3.63 s / 1076 MB / 3.0x | 2.80 s / 1791 MB / 4.4x | 3.71x | 0.52x |
| gribtoarrow `to_parquet`, a file per worker | | 3.33 s / 465 MB / 1.0x | 2.17 s / 641 MB / 1.6x | 1.64 s / 896 MB / 2.2x | 1.46 s / 1403 MB / 3.0x | 2.28x | 1.00x |
| gribtoarrow `to_parquet(single_file=True)` | | 3.17 s / 464 MB / 1.1x | 2.12 s / 644 MB / 1.6x | 1.58 s / 911 MB / 2.3x | 1.46 s / 1430 MB / 3.0x | 2.18x | 1.00x |
| eccodes-python, sequential | 13.33 s / 593 MB / 1.0x | | | | | | |
| eccodes-python, process pool -> parts -> merged 1 file | |  |  |  | 12.46 s / 4056 MB / 2.5x |  | 0.12x |
| eccodes-python, process pool, parts only (merge time subtracted) | |  |  |  | 3.97 s / 4056 MB / 2.5x |  | 0.37x |
| xarray + cfgrib, sequential | 29.22 s / 1581 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | | 31.48 s / 1843 MB / 1.0x | 26.81 s / 2126 MB / 1.2x | 24.82 s / 2575 MB / 1.3x | 24.03 s / 3398 MB / 1.4x | 1.31x | 0.06x |
| xarray + cfgrib + dask distributed, processes (part files) | | 32.64 s / 5196 MB / 1.0x | 29.26 s / 5392 MB / 1.2x | 27.02 s / 6633 MB / 1.4x | 28.05 s / 7763 MB / 1.7x | 1.16x | 0.05x |

**multi**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 6.42 s / 183 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | | 6.54 s / 191 MB / 1.0x | 3.64 s / 199 MB / 1.9x | 2.20 s / 253 MB / 3.2x | 1.63 s / 321 MB / 5.2x | 4.02x | 0.75x |
| gribtoarrow `to_parquet`, a file per worker | | 2.05 s / 197 MB / 1.0x | 1.47 s / 223 MB / 1.6x | 1.22 s / 244 MB / 2.1x | 1.31 s / 274 MB / 2.5x | 1.57x | 0.99x |
| gribtoarrow `to_parquet(single_file=True)` | | 2.01 s / 195 MB / 1.1x | 1.40 s / 218 MB / 1.6x | 1.21 s / 248 MB / 2.1x | 1.29 s / 281 MB / 2.5x | 1.56x | 1.00x |
| eccodes-python, sequential | 6.62 s / 174 MB / 1.0x | | | | | | |
| eccodes-python, process pool -> parts -> merged 1 file | |  |  |  | 7.31 s / 1340 MB / 2.6x |  | 0.17x |
| eccodes-python, process pool, parts only (merge time subtracted) | |  |  |  | 2.35 s / 1340 MB / 2.6x |  | 0.51x |
| xarray + cfgrib, sequential | 27.81 s / 237 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | |  |  |  | 25.33 s / 442 MB / 1.3x |  | 0.05x |

**mixed**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 10.26 s / 455 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | | 10.33 s / 431 MB / 1.0x | 5.59 s / 665 MB / 1.9x | 3.40 s / 1026 MB / 3.2x | 2.45 s / 1777 MB / 5.1x | 4.22x | 0.49x |
| gribtoarrow `to_parquet`, a file per worker | | 3.20 s / 435 MB / 1.0x | 1.98 s / 606 MB / 1.6x | 1.48 s / 877 MB / 2.3x | 1.27 s / 1302 MB / 3.2x | 2.51x | 0.94x |
| gribtoarrow `to_parquet(single_file=True)` | | 3.13 s / 434 MB / 1.0x | 2.00 s / 591 MB / 1.6x | 1.42 s / 844 MB / 2.4x | 1.20 s / 1293 MB / 3.3x | 2.61x | 1.00x |
| eccodes-python, sequential | 13.26 s / 415 MB / 1.0x | | | | | | |
| eccodes-python, process pool -> parts -> merged 1 file | |  |  |  | 12.51 s / 3229 MB / 2.5x |  | 0.10x |
| eccodes-python, process pool, parts only (merge time subtracted) | |  |  |  | 3.90 s / 3229 MB / 2.5x |  | 0.31x |
| xarray + cfgrib, sequential | 122.74 s / 5784 MB / 0.9x (single run) | | | | | | |

### B. Nearest points, N = 100,000, all messages to Parquet

**gfs**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 6.15 s / 241 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | | 6.31 s / 219 MB / 1.0x | 3.73 s / 295 MB / 1.7x | 2.40 s / 399 MB / 2.9x | 1.82 s / 598 MB / 4.2x | 3.47x | 0.77x |
| gribtoarrow `to_parquet`, a file per worker | | 3.02 s / 221 MB / 1.0x | 2.27 s / 302 MB / 1.6x | 1.52 s / 341 MB / 2.1x | 1.40 s / 522 MB / 2.9x | 2.15x | 1.00x |
| gribtoarrow `to_parquet(single_file=True)` | | 2.96 s / 219 MB / 1.0x | 2.22 s / 301 MB / 1.6x | 1.51 s / 321 MB / 2.2x | 1.41 s / 519 MB / 3.0x | 2.10x | 1.00x |
| xarray + cfgrib, sequential | 11.06 s / 1152 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | |  |  | 9.96 s / 418 MB / 1.1x | 9.82 s / 424 MB / 1.1x |  | 0.14x |

**hrrr**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 8.70 s / 417 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | | 8.55 s / 381 MB / 1.0x | 4.86 s / 445 MB / 1.8x | 3.22 s / 587 MB / 2.8x | 2.51 s / 829 MB / 4.3x | 3.41x | 0.76x |
| gribtoarrow `to_parquet`, a file per worker | | 4.17 s / 381 MB / 1.0x | 2.77 s / 407 MB / 1.5x | 2.10 s / 532 MB / 2.1x | 1.90 s / 671 MB / 2.6x | 2.19x | 1.00x |
| gribtoarrow `to_parquet(single_file=True)` | | 3.97 s / 382 MB / 1.0x | 2.66 s / 404 MB / 1.6x | 2.28 s / 608 MB / 2.3x | 1.92 s / 660 MB / 2.6x | 2.06x | 0.99x |
| xarray + cfgrib, sequential | 44.59 s / 1705 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | |  |  |  | 51.47 s / 1706 MB / 1.0x |  | 0.04x |

**multi**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 9.95 s / 235 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | | 10.18 s / 215 MB / 1.0x | 5.68 s / 260 MB / 1.9x | 3.23 s / 361 MB / 3.4x | 2.33 s / 543 MB / 5.7x | 4.37x | 0.77x |
| gribtoarrow `to_parquet`, a file per worker | | 3.11 s / 244 MB / 1.0x | 2.30 s / 303 MB / 1.5x | 1.83 s / 425 MB / 2.2x | 1.88 s / 498 MB / 2.8x | 1.66x | 0.98x |
| gribtoarrow `to_parquet(single_file=True)` | | 2.90 s / 249 MB / 1.1x | 2.13 s / 309 MB / 1.6x | 1.80 s / 430 MB / 2.3x | 1.79 s / 488 MB / 2.4x | 1.63x | 1.00x |
| xarray + cfgrib, sequential | 35.88 s / 735 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | |  |  |  | 36.04 s / 356 MB / 1.0x |  | 0.05x |

**mixed**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 2.24 s / 345 MB / 1.0x | | | | | | |
| gribtoarrow `map`, worker threads write part files | | 2.22 s / 334 MB / 1.0x | 1.70 s / 388 MB / 1.4x | 1.42 s / 487 MB / 1.6x | 1.36 s / 721 MB / 1.9x | 1.64x | 0.90x |
| gribtoarrow `to_parquet`, a file per worker | | 1.63 s / 339 MB / 1.0x | 1.44 s / 418 MB / 1.2x | 1.30 s / 473 MB / 1.4x | 1.23 s / 586 MB / 1.4x | 1.33x | 1.00x |
| gribtoarrow `to_parquet(single_file=True)` | | 1.61 s / 344 MB / 1.0x | 1.42 s / 425 MB / 1.2x | 1.29 s / 483 MB / 1.4x | 1.24 s / 576 MB / 1.4x | 1.29x | 0.99x |
| xarray + cfgrib, sequential | 114.83 s / 6037 MB / 0.9x (single run) | | | | | | |
