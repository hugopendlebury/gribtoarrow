#### (a) one global field, 2m_temperature, 1 hour -> in memory [network]

Link at the start of the session: 5.2, 5.5 MB/s.

| tool | process wall s, median (runs) | in-process s (after imports) | peak RSS MB | MB downloaded | requests | wall time / gribtoarrow | session |
|---|---|---|---|---|---|---|---|
| gribtoarrow (iterate fields) | **1.75** (2.23, 1.75, 1.54) | 1.59 | 232 | 2.5 | 24 | 1 (ref.) | rerun_a |
| xarray + zarr-python 3 | **2.52** (2.26, 2.52, 2.59) | 2.36 | 204 | 2.6 | 30 | 1.44x | rerun_a |
| xarray + zarr-python 3 + Dask threads | **2.73** (2.68, 2.73, 3.14) | 2.50 | 692 | 2.7 | 34 | 1.56x | net_a |
| xarray + zarrs-python | **1.81** (1.84, 1.81, 1.71) | 1.65 | 212 | n/a | n/a | 1.03x | net_a |
| TensorStore | **0.75** (0.75, 0.64, 1.09) | 0.65 | 81 | 2.3 | 2 | 0.43x | rerun_a |

#### (b) 3 single-level variables x 24 hours -> Parquet (long format) [network]

Link at the start of the session: 4.4, 5.8 MB/s.

| tool | process wall s, median (runs) | in-process s (after imports) | peak RSS MB | MB downloaded | requests | wall time / gribtoarrow | session |
|---|---|---|---|---|---|---|---|
| gribtoarrow (iterate fields) | **62.06** (104.53, 62.06, 60.36) | 61.90 | 634 | 216.4 | 95 | 1 (ref.) | rerun_b |
| gribtoarrow `map` (8 threads) + 1 writer | **35.57** (35.57, 30.55, 36.49) | 35.41 | 1,280 | 216.4 | 95 | 0.57x | rerun_b |
| gribtoarrow `to_parquet` (4 workers) | **31.78** (31.43, 31.78, 34.03) | 31.63 | 779 | 216.4 | 95 | 0.51x | rerun_b |
| xarray + zarr-python 3 | **38.85** (38.05, 38.85, 40.22) | 38.69 | 713 | 216.4 | 101 | 0.63x | rerun_b |
| xarray + zarr-python 3 + Dask threads | **40.39** (39.10, 40.47, 40.39) | 40.13 | 1,675 | 216.6 | 105 | 0.65x | net_b |
| xarray + zarrs-python | **41.89** (40.19, 41.89, 42.43) | 41.75 | 710 | n/a | n/a | 0.68x | net_b |
| TensorStore | **37.09** (37.54, 37.08, 37.09) | 36.97 | 705 | 216.2 | 75 | 0.60x | net_b |

#### (c) 2m_temperature, 1,000 scattered global points x 168 hours [network]

Link at the start of the session: 4.2, 5.9 MB/s.

| tool | process wall s, median (runs) | in-process s (after imports) | peak RSS MB | MB downloaded | requests | wall time / gribtoarrow | session |
|---|---|---|---|---|---|---|---|
| gribtoarrow (iterate fields) | **64.04** (63.25, 65.18, 64.04) | 63.90 | 917 | 393.9 | 359 | 1 (ref.) | rerun_c_scattered |
| gribtoarrow, 32 MiB chunk cache | **62.40** (62.40, 63.18, 61.50) | 62.25 | 417 | 393.9 | 359 | 0.97x | rerun_c_scattered |
| xarray + zarr-python 3 | **58.35** (58.21, 58.35, 58.44) | 58.19 | 256 | 393.5 | 197 | 0.91x | rerun_c_scattered |
| xarray + zarr-python 3 + Dask threads | **57.36** (56.34, 57.36, 74.69) | 57.14 | 723 | 393.7 | 201 | 0.90x | net_c_scattered |
| xarray + zarrs-python | **55.55** (55.03, 55.55, 70.59) | 55.41 | 258 | n/a | n/a | 0.87x | net_c_scattered |
| TensorStore | **53.41** (52.82, 53.41, 74.22) | 53.31 | 159 | 393.3 | 169 | 0.83x | net_c_scattered |

#### (c) 2m_temperature, 1,000 clustered points (5x5 degree box over the UK) x 168 hours [network]

Link at the start of the session: 5.8, 5.9 MB/s.

| tool | process wall s, median (runs) | in-process s (after imports) | peak RSS MB | MB downloaded | requests | wall time / gribtoarrow | session |
|---|---|---|---|---|---|---|---|
| gribtoarrow (iterate fields) | **13.02** (13.02, 12.52, 14.43) | 12.83 | 273 | 53.5 | 359 | 1 (ref.) | rerun_c_clustered |
| xarray + zarr-python 3 | **57.94** (57.94, 58.45, 56.98) | 57.74 | 256 | 393.5 | 197 | 4.45x | rerun_c_clustered |
| xarray + zarr-python 3 + Dask threads | **55.29** (55.29, 54.91, 57.00) | 55.05 | 729 | 393.7 | 201 | 4.25x | net_c_clustered |
| xarray + zarrs-python | **53.78** (53.77, 53.78, 56.26) | 53.61 | 262 | n/a | n/a | 4.13x | net_c_clustered |
| TensorStore | **52.94** (53.42, 52.06, 52.94) | 52.83 | 155 | 393.3 | 169 | 4.07x | net_c_clustered |

#### (c) 2m_temperature, 1,000 clustered points (5x5 degree box over the UK) x 720 hours [network]

Link at the start of the session: 4.6, 6.3 MB/s.

| tool | process wall s, median (runs) | in-process s (after imports) | peak RSS MB | MB downloaded | requests | wall time / gribtoarrow | session |
|---|---|---|---|---|---|---|---|
| gribtoarrow (iterate fields) | **69.20** (71.64, 69.20, 58.31) | 69.04 | 526 | 229.3 | 1463 | 1 (ref.) | long_c720_gta |
| xarray + zarr-python 3 | **271.51** (271.51) | 271.32 | 313 | 1,687.9 | 749 | 3.92x | long_c720_others |
| TensorStore | **274.63** (274.63) | 274.48 | 165 | 1,687.7 | 721 | 3.97x | long_c720_others |

#### (d) temperature, 10 clustered points x 37 levels x 6 hours [network]

Link at the start of the session: 5.4, 5.9 MB/s.

| tool | process wall s, median (runs) | in-process s (after imports) | peak RSS MB | MB downloaded | requests | wall time / gribtoarrow | session |
|---|---|---|---|---|---|---|---|
| gribtoarrow (iterate fields) | **13.80** (13.80, 14.54, 13.68) | 13.65 | 464 | 78.7 | 252 | 1 (ref.) | rerun_d_clustered |
| xarray + zarr-python 3 | **70.55** (70.55, 70.51, 71.94) | 70.42 | 997 | 511.5 | 35 | 5.11x | rerun_d_clustered |
| xarray + zarr-python 3 + Dask threads | **73.82** (73.82, 72.40, 77.64) | 73.57 | 1,905 | 511.6 | 39 | 5.35x | net_d_clustered |
| xarray + zarrs-python | **72.31** (72.31, 70.85, 76.92) | 72.14 | 1,032 | n/a | n/a | 5.24x | net_d_clustered |
| TensorStore | **69.97** (70.33, 69.97, 69.87) | 69.88 | 946 | 511.3 | 7 | 5.07x | net_d_clustered |

#### (d) temperature, 10 clustered points x 37 levels x 24 hours [network]

Link at the start of the session: 3.7, 5.8 MB/s.

| tool | process wall s, median (runs) | in-process s (after imports) | peak RSS MB | MB downloaded | requests | wall time / gribtoarrow | session |
|---|---|---|---|---|---|---|---|
| gribtoarrow (iterate fields) | **54.50** (54.14, 59.06, 54.50) | 54.34 | 951 | 314.1 | 936 | 1 (ref.) | long_d24_gta |
| xarray + zarr-python 3 | **448.09** (448.09) | 447.92 | 1,537 | 2,044.9 | 53 | 8.22x | long_d24_others |
| TensorStore | **394.84** (394.84) | 394.70 | 2,090 | 2,044.7 | 25 | 7.25x | long_d24_others |

#### (d) temperature, 10 scattered points x 37 levels x 3 hours [network]

Link at the start of the session: 5.4, 5.5 MB/s.

| tool | process wall s, median (runs) | in-process s (after imports) | peak RSS MB | MB downloaded | requests | wall time / gribtoarrow | session |
|---|---|---|---|---|---|---|---|
| gribtoarrow (iterate fields) | **37.11** (36.79, 37.11, 41.06) | 36.95 | 935 | 255.9 | 30 | 1 (ref.) | rerun_d_scattered |
| xarray + zarr-python 3 | **42.07** (36.17, 42.07, 44.78) | 41.92 | 797 | 255.9 | 32 | 1.13x | rerun_d_scattered |
| xarray + zarr-python 3 + Dask threads | **40.38** (38.64, 40.38, 41.44) | 40.17 | 1,305 | 256.0 | 36 | 1.09x | net_d_scattered |
| xarray + zarrs-python | **40.36** (39.34, 40.44, 40.36) | 40.20 | 756 | n/a | n/a | 1.09x | net_d_scattered |
| TensorStore | **37.71** (35.75, 37.71, 38.08) | 37.62 | 600 | 255.7 | 4 | 1.02x | net_d_scattered |

#### (a) one global field, 2m_temperature, 1 hour -> in memory [local copy]

| tool | process wall s, median (runs) | in-process s (after imports) | peak RSS MB | MB downloaded | requests | wall time / gribtoarrow | session |
|---|---|---|---|---|---|---|---|
| gribtoarrow (iterate fields) | **0.36** (0.44, 0.36, 0.36) | 0.22 | 227 | 2.5 | 24 | 1 (ref.) | local_a |
| xarray + zarr-python 3 | **0.49** (0.54, 0.48, 0.49) | 0.38 | 190 | n/a | n/a | 1.36x | local_a |
| xarray + zarr-python 3 + Dask threads | **1.50** (1.63, 1.50, 1.48) | 1.33 | 675 | n/a | n/a | 4.14x | local_a |
| xarray + zarrs-python | **0.49** (0.51, 0.49, 0.49) | 0.37 | 197 | n/a | n/a | 1.36x | local_a |
| TensorStore | **0.12** (0.12, 0.11, 0.12) | 0.04 | 74 | n/a | n/a | 0.33x | local_a |

#### (c) 2m_temperature, 1,000 scattered global points x 48 hours [local copy]

| tool | process wall s, median (runs) | in-process s (after imports) | peak RSS MB | MB downloaded | requests | wall time / gribtoarrow | session |
|---|---|---|---|---|---|---|---|
| gribtoarrow (iterate fields) | **0.42** (0.42, 0.40, 0.42) | 0.27 | 493 | 112.6 | 119 | 1 (ref.) | local_c |
| xarray + zarr-python 3 | **0.52** (0.52, 0.54, 0.51) | 0.40 | 262 | n/a | n/a | 1.25x | local_c |
| xarray + zarr-python 3 + Dask threads | **1.55** (1.55, 1.57, 1.53) | 1.38 | 731 | n/a | n/a | 3.72x | local_c |
| xarray + zarrs-python | **0.53** (0.53, 0.54, 0.52) | 0.41 | 267 | n/a | n/a | 1.27x | local_c |
| TensorStore | **0.17** (0.18, 0.16, 0.17) | 0.08 | 202 | n/a | n/a | 0.40x | local_c |

#### (c) 2m_temperature, 1,000 clustered points (5x5 degree box over the UK) x 48 hours [local copy]

| tool | process wall s, median (runs) | in-process s (after imports) | peak RSS MB | MB downloaded | requests | wall time / gribtoarrow | session |
|---|---|---|---|---|---|---|---|
| gribtoarrow (iterate fields) | **0.39** (0.39, 0.39, 0.38) | 0.24 | 216 | 15.4 | 119 | 1 (ref.) | local_c |
| xarray + zarr-python 3 | **0.51** (0.50, 0.52, 0.51) | 0.40 | 260 | n/a | n/a | 1.32x | local_c |
| xarray + zarr-python 3 + Dask threads | **1.54** (1.54, 1.55, 1.54) | 1.36 | 731 | n/a | n/a | 3.96x | local_c |
| xarray + zarrs-python | **0.51** (0.51, 0.52, 0.51) | 0.40 | 266 | n/a | n/a | 1.31x | local_c |
| TensorStore | **0.17** (0.17, 0.17, 0.18) | 0.08 | 221 | n/a | n/a | 0.45x | local_c |

#### (d) temperature, 10 clustered points x 37 levels x 3 hours [local copy]

| tool | process wall s, median (runs) | in-process s (after imports) | peak RSS MB | MB downloaded | requests | wall time / gribtoarrow | session |
|---|---|---|---|---|---|---|---|
| gribtoarrow (iterate fields) | **0.40** (0.42, 0.38, 0.40) | 0.26 | 334 | 39.5 | 138 | 1 (ref.) | local_d |
| xarray + zarr-python 3 | **0.63** (0.67, 0.63, 0.63) | 0.49 | 897 | n/a | n/a | 1.57x | local_d |
| xarray + zarr-python 3 + Dask threads | **1.72** (1.72, 1.78, 1.66) | 1.51 | 1,815 | n/a | n/a | 4.27x | local_d |
| xarray + zarrs-python | **0.63** (0.62, 0.64, 0.63) | 0.50 | 901 | n/a | n/a | 1.55x | local_d |
| TensorStore | **0.27** (0.30, 0.27, 0.27) | 0.19 | 784 | n/a | n/a | 0.67x | local_d |

#### (d) temperature, 10 scattered points x 37 levels x 3 hours [local copy]

| tool | process wall s, median (runs) | in-process s (after imports) | peak RSS MB | MB downloaded | requests | wall time / gribtoarrow | session |
|---|---|---|---|---|---|---|---|
| gribtoarrow (iterate fields) | **0.52** (0.51, 0.52, 0.52) | 0.37 | 930 | 255.9 | 30 | 1 (ref.) | local_d |
| xarray + zarr-python 3 | **0.63** (0.62, 0.63, 0.63) | 0.50 | 898 | n/a | n/a | 1.22x | local_d |
| xarray + zarr-python 3 + Dask threads | **1.80** (1.71, 1.80, 1.80) | 1.60 | 1,815 | n/a | n/a | 3.47x | local_d |
| xarray + zarrs-python | **0.63** (0.63, 0.64, 0.62) | 0.50 | 902 | n/a | n/a | 1.21x | local_d |
| TensorStore | **0.27** (0.28, 0.27, 0.27) | 0.19 | 784 | n/a | n/a | 0.52x | local_d |

