### A. Full decode to Parquet

**gfs**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 9.94 s / 351 MB / 1.0x | | | | | | |
| gribtoarrow `map` -> 1 file | | 8.26 s / 366 MB / 1.2x | 8.27 s / 567 MB / 1.2x | 8.33 s / 900 MB / 1.2x | 8.39 s / 1565 MB / 1.3x | 0.98x | 0.27x |
| gribtoarrow `map`, worker threads write part files | | 10.09 s / 301 MB / 1.0x | 5.43 s / 404 MB / 1.9x | 3.18 s / 615 MB / 3.3x | 2.27 s / 1024 MB / 5.4x | 4.45x | 1.00x |
| eccodes-python, sequential | 10.71 s / 364 MB / 1.0x | | | | | | |
| eccodes-python, process pool -> parts -> merged 1 file | | 19.24 s / 576 MB / 1.1x | 14.58 s / 815 MB / 1.5x | 12.12 s / 1537 MB / 1.8x | 11.17 s / 2948 MB / 2.4x | 1.72x | 0.20x |
| eccodes-python, process pool, parts only (merge time subtracted) | | 10.94 s / 576 MB / 1.1x | 6.27 s / 815 MB / 1.5x | 3.82 s / 1537 MB / 1.8x | 2.87 s / 2948 MB / 2.4x | 3.81x | 0.79x |
| eccodes-python, threads -> 1 file | | 8.36 s / 377 MB / 1.3x | 8.37 s / 603 MB / 1.3x | 8.38 s / 1018 MB / 1.3x | 8.39 s / 1783 MB / 1.3x | 1.00x | 0.27x |
| xarray + cfgrib, sequential | 11.30 s / 484 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | | 11.82 s / 417 MB / 1.0x | 7.25 s / 554 MB / 1.6x | 5.04 s / 787 MB / 2.4x | 4.07 s / 1303 MB / 3.3x | 2.90x | 0.56x |
| xarray + cfgrib + dask distributed, processes (part files) | | 12.76 s / 685 MB / 1.0x | 8.45 s / 1293 MB / 1.7x | 6.39 s / 1996 MB / 2.5x | 5.54 s / 3414 MB / 4.1x | 2.30x | 0.41x |

**hrrr**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 10.33 s / 589 MB / 1.0x | | | | | | |
| gribtoarrow `map` -> 1 file | | 9.25 s / 605 MB / 1.1x | 8.97 s / 924 MB / 1.2x | 9.10 s / 1370 MB / 1.2x | 9.06 s / 2190 MB / 1.2x | 1.02x | 0.30x |
| gribtoarrow `map`, worker threads write part files | | 10.58 s / 483 MB / 1.0x | 6.11 s / 677 MB / 1.7x | 3.57 s / 1075 MB / 3.0x | 2.71 s / 1744 MB / 4.5x | 3.90x | 1.00x |
| eccodes-python, sequential | 13.57 s / 595 MB / 1.0x | | | | | | |
| eccodes-python, process pool -> parts -> merged 1 file | | 23.01 s / 955 MB / 1.1x | 18.09 s / 1277 MB / 1.4x | 14.46 s / 2311 MB / 1.9x | 12.52 s / 4067 MB / 2.4x | 1.84x | 0.22x |
| eccodes-python, process pool, parts only (merge time subtracted) | | 14.31 s / 955 MB / 1.1x | 9.46 s / 1277 MB / 1.4x | 5.79 s / 2311 MB / 1.9x | 4.02 s / 4067 MB / 2.4x | 3.56x | 0.67x |
| eccodes-python, threads -> 1 file | | 10.41 s / 623 MB / 1.3x | 9.59 s / 1001 MB / 1.4x | 9.44 s / 1519 MB / 1.5x | 9.63 s / 2363 MB / 1.4x | 1.08x | 0.29x |
| xarray + cfgrib, sequential | 29.61 s / 1583 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | | 32.20 s / 1847 MB / 1.0x | 35.11 s / 1503 MB / 1.0x | 28.15 s / 2519 MB / 1.2x | 25.72 s / 3376 MB / 1.4x | 1.25x | 0.11x |
| xarray + cfgrib + dask distributed, processes (part files) | | 33.63 s / 5186 MB / 1.0x | 29.52 s / 5448 MB / 1.2x | 27.53 s / 6397 MB / 1.4x | 27.73 s / 7133 MB / 1.8x | 1.21x | 0.10x |

**multi**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 6.32 s / 176 MB / 1.0x | | | | | | |
| gribtoarrow `map` -> 1 file | | 5.18 s / 178 MB / 1.2x | 5.17 s / 195 MB / 1.2x | 5.17 s / 222 MB / 1.2x | 5.19 s / 312 MB / 1.2x | 1.00x | 0.29x |
| gribtoarrow `map`, worker threads write part files | | 6.38 s / 171 MB / 1.0x | 3.57 s / 192 MB / 1.9x | 2.15 s / 238 MB / 3.2x | 1.51 s / 330 MB / 5.5x | 4.21x | 1.00x |
| eccodes-python, sequential | 6.55 s / 176 MB / 1.0x | | | | | | |
| eccodes-python, process pool -> parts -> merged 1 file | | 12.20 s / 264 MB / 1.1x | 9.27 s / 427 MB / 1.5x | 7.80 s / 726 MB / 1.9x | 7.23 s / 1346 MB / 2.6x | 1.69x | 0.21x |
| eccodes-python, process pool, parts only (merge time subtracted) | | 7.24 s / 264 MB / 1.1x | 4.31 s / 427 MB / 1.5x | 2.84 s / 726 MB / 1.9x | 2.27 s / 1346 MB / 2.6x | 3.18x | 0.67x |
| eccodes-python, threads -> 1 file | | 5.52 s / 176 MB / 1.3x | 5.22 s / 197 MB / 1.3x | 5.33 s / 239 MB / 1.3x | 5.27 s / 325 MB / 1.3x | 1.05x | 0.29x |
| xarray + cfgrib, sequential | 28.07 s / 238 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | | 29.81 s / 313 MB / 1.0x | 26.93 s / 327 MB / 1.1x | 25.52 s / 362 MB / 1.2x | 25.22 s / 444 MB / 1.3x | 1.18x | 0.06x |
| xarray + cfgrib + dask distributed, processes (part files) | | 33.20 s / 677 MB / 1.0x | 29.15 s / 907 MB / 1.2x | 27.45 s / 1359 MB / 1.4x | 27.84 s / 2205 MB / 1.8x | 1.19x | 0.06x |

**mixed**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 10.08 s / 447 MB / 1.0x | | | | | | |
| gribtoarrow `map` -> 1 file | | 9.85 s / 450 MB / 1.0x | 8.42 s / 586 MB / 1.2x | 8.47 s / 938 MB / 1.2x | 8.53 s / 1608 MB / 1.2x | 1.15x | 0.27x |
| gribtoarrow `map`, worker threads write part files | | 10.13 s / 424 MB / 1.0x | 5.39 s / 642 MB / 1.9x | 3.23 s / 997 MB / 3.3x | 2.30 s / 1669 MB / 5.3x | 4.41x | 1.00x |
| eccodes-python, sequential | 13.15 s / 417 MB / 1.0x | | | | | | |
| eccodes-python, process pool -> parts -> merged 1 file | | 21.99 s / 638 MB / 1.1x | 16.75 s / 919 MB / 1.5x | 13.44 s / 1696 MB / 1.9x | 12.19 s / 3243 MB / 2.5x | 1.80x | 0.19x |
| eccodes-python, process pool, parts only (merge time subtracted) | | 13.48 s / 638 MB / 1.1x | 8.24 s / 919 MB / 1.5x | 4.95 s / 1696 MB / 1.9x | 3.69 s / 3243 MB / 2.5x | 3.66x | 0.62x |
| eccodes-python, threads -> 1 file | | 12.92 s / 417 MB / 1.0x | 8.49 s / 630 MB / 1.6x | 8.55 s / 1053 MB / 1.6x | 8.68 s / 1818 MB / 1.5x | 1.49x | 0.27x |

### B. Nearest points, N = 100,000, all messages to Parquet

**gfs**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 6.79 s / 227 MB / 1.0x | | | | | | |
| gribtoarrow `map` -> 1 file | | 5.15 s / 219 MB / 1.3x | 5.17 s / 275 MB / 1.3x | 5.32 s / 373 MB / 1.3x | 5.07 s / 536 MB / 1.4x | 1.02x | 0.49x |
| gribtoarrow `map`, worker threads write part files | | 7.23 s / 222 MB / 1.0x | 4.25 s / 285 MB / 1.7x | 2.90 s / 400 MB / 2.5x | 2.49 s / 588 MB / 3.5x | 2.90x | 1.00x |
| eccodes-python, sequential | 6.24 s / 320 MB / 1.0x | | | | | | |
| eccodes-python, process pool -> parts -> merged 1 file | | 10.22 s / 401 MB / 1.1x | 7.74 s / 720 MB / 1.5x | 6.83 s / 1342 MB / 2.1x | 6.30 s / 2566 MB / 3.3x | 1.62x | 0.40x |
| eccodes-python, process pool, parts only (merge time subtracted) | | 6.37 s / 401 MB / 1.1x | 3.86 s / 720 MB / 1.5x | 2.69 s / 1342 MB / 2.1x | 2.49 s / 2566 MB / 3.3x | 2.56x | 1.00x |
| eccodes-python, threads -> 1 file | | 4.72 s / 319 MB / 1.3x | 4.65 s / 347 MB / 1.3x | 4.60 s / 397 MB / 1.3x | 4.65 s / 556 MB / 1.3x | 1.01x | 0.54x |
| xarray + cfgrib, sequential | 11.26 s / 1154 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | | 11.01 s / 402 MB / 1.0x | 10.24 s / 416 MB / 1.1x | 10.06 s / 410 MB / 1.1x | 10.22 s / 407 MB / 1.1x | 1.08x | 0.25x |
| xarray + cfgrib + dask distributed, processes (part files) | | 15.40 s / 707 MB / 0.9x | 13.36 s / 956 MB / 1.1x | 11.51 s / 1353 MB / 1.5x | 12.40 s / 2174 MB / 2.0x | 1.24x | 0.22x |

**hrrr**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 8.82 s / 385 MB / 1.0x | | | | | | |
| gribtoarrow `map` -> 1 file | | 6.13 s / 411 MB / 1.4x | 6.13 s / 437 MB / 1.4x | 6.12 s / 539 MB / 1.4x | 6.19 s / 772 MB / 1.4x | 0.99x | 0.41x |
| gribtoarrow `map`, worker threads write part files | | 8.59 s / 375 MB / 1.0x | 4.89 s / 444 MB / 1.8x | 3.11 s / 569 MB / 2.9x | 2.50 s / 813 MB / 4.4x | 3.44x | 1.00x |
| eccodes-python, sequential | 8.65 s / 413 MB / 1.0x | | | | | | |
| eccodes-python, process pool -> parts -> merged 1 file | | 13.91 s / 529 MB / 1.1x | 11.28 s / 916 MB / 1.5x | 9.55 s / 1718 MB / 2.1x | 9.07 s / 3305 MB / 3.3x | 1.53x | 0.28x |
| eccodes-python, process pool, parts only (merge time subtracted) | | 8.74 s / 529 MB / 1.1x | 6.18 s / 916 MB / 1.5x | 4.45 s / 1718 MB / 2.1x | 3.89 s / 3305 MB / 3.3x | 2.25x | 0.64x |
| eccodes-python, threads -> 1 file | | 6.37 s / 437 MB / 1.3x | 6.49 s / 492 MB / 1.3x | 6.41 s / 520 MB / 1.3x | 6.42 s / 766 MB / 1.3x | 0.99x | 0.39x |
| xarray + cfgrib, sequential | 44.80 s / 1699 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | | 53.57 s / 1694 MB / 1.0x | 52.60 s / 1699 MB / 1.0x | 52.16 s / 1704 MB / 1.0x | 52.42 s / 1698 MB / 1.0x | 1.02x | 0.05x |
| xarray + cfgrib + dask distributed, processes (part files) | | 66.70 s / 2198 MB / 1.0x | 60.56 s / 2527 MB / 1.1x | 59.75 s / 3033 MB / 1.2x | 61.64 s / 4058 MB / 1.3x | 1.08x | 0.04x |

**multi**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 11.44 s / 216 MB / 1.0x | | | | | | |
| gribtoarrow `map` -> 1 file | | 9.37 s / 219 MB / 1.2x | 8.99 s / 252 MB / 1.2x | 8.58 s / 294 MB / 1.3x | 8.52 s / 395 MB / 1.3x | 1.10x | 0.29x |
| gribtoarrow `map`, worker threads write part files | | 11.19 s / 199 MB / 1.0x | 6.27 s / 253 MB / 1.9x | 3.51 s / 359 MB / 3.4x | 2.49 s / 556 MB / 5.6x | 4.49x | 1.00x |
| eccodes-python, sequential | 10.23 s / 243 MB / 1.0x | | | | | | |
| eccodes-python, sequential (eccodes nearest search, index reuse) | 13.16 s / 228 MB / 1.0x | | | | | | |
| eccodes-python, process pool -> parts -> merged 1 file | | 18.44 s / 349 MB / 1.1x | 14.13 s / 558 MB / 1.5x | 11.84 s / 978 MB / 2.0x | 11.08 s / 1838 MB / 2.7x | 1.66x | 0.23x |
| eccodes-python, process pool -> parts -> merged 1 file (eccodes nearest search, index reuse) | | 21.35 s / 351 MB / 1.1x | 15.95 s / 521 MB / 1.6x | 13.32 s / 909 MB / 2.2x | 12.75 s / 1691 MB / 3.4x | 1.67x | 0.20x |
| eccodes-python, process pool, parts only (merge time subtracted) | | 10.40 s / 349 MB / 1.1x | 5.99 s / 558 MB / 1.5x | 3.71 s / 978 MB / 2.0x | 2.90 s / 1838 MB / 2.7x | 3.58x | 0.86x |
| eccodes-python, process pool, parts only (merge time subtracted) (eccodes nearest search, index reuse) | | 13.13 s / 351 MB / 1.1x | 7.90 s / 521 MB / 1.6x | 5.12 s / 909 MB / 2.2x | 4.67 s / 1691 MB / 3.4x | 2.81x | 0.53x |
| eccodes-python, threads -> 1 file | | 8.42 s / 248 MB / 1.2x | 8.35 s / 262 MB / 1.2x | 8.31 s / 298 MB / 1.2x | 8.30 s / 408 MB / 1.2x | 1.01x | 0.30x |
| eccodes-python, threads -> 1 file (eccodes nearest search, index reuse) | | 9.57 s / 239 MB / 1.4x | 9.38 s / 249 MB / 1.4x | 9.40 s / 293 MB / 1.4x | 9.37 s / 375 MB / 1.4x | 1.02x | 0.27x |
| xarray + cfgrib, sequential | 35.86 s / 704 MB / 1.0x | | | | | | |
| xarray + cfgrib + dask threads (part files) | | 36.26 s / 353 MB / 1.0x | 35.96 s / 354 MB / 1.0x | 36.08 s / 355 MB / 1.0x | 35.85 s / 355 MB / 1.0x | 1.01x | 0.07x |
| xarray + cfgrib + dask distributed, processes (part files) | | 56.91 s / 704 MB / 0.8x | 50.28 s / 922 MB / 1.0x | 45.43 s / 1303 MB / 1.2x | 46.38 s / 1982 MB / 1.4x | 1.23x | 0.05x |

**mixed**

| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |
|---|---|---|---|---|---|---|---|
| gribtoarrow, sequential loop | 2.13 s / 331 MB / 1.0x | | | | | | |
| gribtoarrow `map` -> 1 file | | 2.12 s / 338 MB / 1.0x | 1.82 s / 364 MB / 1.2x | 1.78 s / 413 MB / 1.2x | 1.79 s / 575 MB / 1.2x | 1.19x | 0.73x |
| gribtoarrow `map`, worker threads write part files | | 2.20 s / 332 MB / 1.0x | 1.62 s / 384 MB / 1.3x | 1.35 s / 486 MB / 1.7x | 1.30 s / 722 MB / 1.9x | 1.69x | 1.00x |
| eccodes-python, sequential | 2.40 s / 357 MB / 1.0x | | | | | | |
| eccodes-python, process pool -> parts -> merged 1 file | | 3.30 s / 442 MB / 1.0x | 2.89 s / 790 MB / 1.6x | 2.66 s / 1499 MB / 2.8x | 2.87 s / 2929 MB / 5.4x | 1.15x | 0.49x |
| eccodes-python, process pool, parts only (merge time subtracted) | | 2.53 s / 442 MB / 1.0x | 2.12 s / 790 MB / 1.6x | 1.89 s / 1499 MB / 2.8x | 2.10 s / 2929 MB / 5.4x | 1.21x | 0.69x |
| eccodes-python, threads -> 1 file | | 2.36 s / 377 MB / 1.0x | 2.07 s / 400 MB / 1.2x | 2.06 s / 415 MB / 1.2x | 2.07 s / 579 MB / 1.2x | 1.14x | 0.63x |
