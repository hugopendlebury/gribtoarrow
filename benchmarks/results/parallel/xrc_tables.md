
**Full decode -> Parquet** (single run each; open = cfgrib open + `chunk`, rest = decode/select + Parquet)

| dataset | variant | scheduler | wall s | open s | rest s | peak RSS MB | dask tasks | = eager output |
|---|---|---|---|---|---|---|---|---|
| gfs | eager (no chunks) | synchronous | 11.5 | 1.7 | 9.8 | 510 | 0 | reference |
| gfs | `chunks={}` | synchronous | 25.1 | 1.8 | 23.3 | 813 | 27 | bit-identical |
| gfs | `chunks={}` | threads 8 | 25.1 | 1.8 | 23.4 | 813 | 27 | bit-identical |
| gfs | one message per chunk | synchronous | 11.6 | 1.7 | 9.9 | 523 | 158 | bit-identical |
| gfs | one message per chunk | threads 4 | 11.6 | 1.7 | 9.9 | 523 | 158 | bit-identical |
| gfs | one message per chunk | threads 8 | 11.7 | 1.7 | 10.0 | 523 | 158 | bit-identical |
| gfs | one message per chunk | distributed, 4 procs | 17.4 | 1.7 | 15.7 | 1197 | 158 | bit-identical |
| hrrr | eager (no chunks) | synchronous | 29.1 | 19.3 | 9.8 | 1607 | 0 | reference |
| hrrr | `chunks={}` | synchronous | 36.7 | 24.5 | 12.2 | 1789 | 363 | bit-identical |
| hrrr | `chunks={}` | threads 8 | 36.7 | 24.4 | 12.3 | 1791 | 363 | bit-identical |
| hrrr | one message per chunk | synchronous | 31.5 | 21.1 | 10.4 | 2027 | 279 | bit-identical |
| hrrr | one message per chunk | threads 4 | 31.5 | 21.0 | 10.4 | 2026 | 279 | bit-identical |
| hrrr | one message per chunk | threads 8 | 31.5 | 21.2 | 10.3 | 2026 | 279 | bit-identical |
| hrrr | one message per chunk | distributed, 4 procs | 34.9 | 21.6 | 13.3 | 2488 | 279 | bit-identical |
| multi | eager (no chunks) | synchronous | 27.8 | 21.2 | 6.6 | 265 | 0 | reference |
| multi | `chunks={}` | synchronous | 38.7 | 21.4 | 17.3 | 305 | 111 | bit-identical |
| multi | `chunks={}` | threads 8 | 38.7 | 21.3 | 17.4 | 306 | 111 | bit-identical |
| multi | one message per chunk | synchronous | 29.1 | 21.1 | 8.0 | 282 | 736 | bit-identical |
| multi | one message per chunk | threads 4 | 29.2 | 21.1 | 8.1 | 279 | 736 | bit-identical |
| multi | one message per chunk | threads 8 | 29.2 | 21.1 | 8.1 | 278 | 736 | bit-identical |
| mixed | eager (no chunks) | synchronous | 121.5 | 111.3 | 10.2 | 7035 | 0 | reference |
| mixed | `chunks={}` | synchronous | failed after 107 s | | | 6513 (last sample) | n/a | no output |
| mixed | one message per chunk | synchronous | 124.0 | 112.3 | 11.8 | 7604 | 79 | bit-identical |
| mixed | one message per chunk | threads 8 | 120.2 | 109.5 | 10.7 | 8474 | 79 | bit-identical |

**Nearest points, N = 100,000** (single run each; open = cfgrib open + `chunk`, rest = decode/select + Parquet)

| dataset | variant | scheduler | wall s | open s | rest s | peak RSS MB | dask tasks | = eager output |
|---|---|---|---|---|---|---|---|---|
| gfs | eager (no chunks) | synchronous | 11.2 | 1.7 | 9.5 | 1182 | 0 | reference |
| gfs | `chunks={}` | synchronous | 8.4 | 1.8 | 6.6 | 702 | 27 | bit-identical |
| gfs | `chunks={}` | threads 8 | 8.4 | 1.8 | 6.6 | 688 | 27 | bit-identical |
| gfs | one message per chunk | synchronous | 10.6 | 1.7 | 8.9 | 416 | 158 | bit-identical |
| gfs | one message per chunk | threads 4 | 9.7 | 1.7 | 8.1 | 424 | 158 | bit-identical |
| gfs | one message per chunk | threads 8 | 9.7 | 1.7 | 8.0 | 413 | 158 | bit-identical |
| gfs | one message per chunk | distributed, 4 procs | 11.2 | 1.7 | 9.5 | 1432 | 158 | bit-identical |
| hrrr | eager (no chunks) | synchronous | 43.9 | 19.1 | 24.8 | 1715 | 0 | reference |
| hrrr | `chunks={}` | synchronous | 55.3 | 24.4 | 30.9 | 1458 | 363 | bit-identical |
| hrrr | `chunks={}` | threads 8 | 54.1 | 24.5 | 29.7 | 1493 | 363 | bit-identical |
| hrrr | one message per chunk | synchronous | 51.8 | 21.2 | 30.6 | 1691 | 279 | bit-identical |
| hrrr | one message per chunk | threads 4 | 50.1 | 21.0 | 29.1 | 1697 | 279 | bit-identical |
| hrrr | one message per chunk | threads 8 | 50.4 | 21.1 | 29.3 | 1707 | 279 | bit-identical |
| hrrr | one message per chunk | distributed, 4 procs | 59.4 | 21.6 | 37.7 | 3042 | 279 | bit-identical |
| multi | eager (no chunks) | synchronous | 35.8 | 21.1 | 14.7 | 764 | 0 | reference |
| multi | `chunks={}` | synchronous | 31.9 | 21.4 | 10.5 | 394 | 111 | bit-identical |
| multi | `chunks={}` | threads 8 | 31.9 | 21.3 | 10.6 | 400 | 111 | bit-identical |
| multi | one message per chunk | synchronous | 35.6 | 21.1 | 14.5 | 354 | 736 | bit-identical |
| multi | one message per chunk | threads 4 | 35.6 | 21.1 | 14.5 | 354 | 736 | bit-identical |
| multi | one message per chunk | threads 8 | 36.0 | 21.4 | 14.5 | 356 | 736 | bit-identical |
| mixed | eager (no chunks) | synchronous | 112.5 | 109.0 | 3.5 | 7829 | 0 | reference |
| mixed | `chunks={}` | synchronous | failed after 108 s | | | 7556 (last sample) | n/a | no output |
| mixed | one message per chunk | synchronous | 116.0 | 111.5 | 4.5 | 7712 | 79 | bit-identical |
| mixed | one message per chunk | threads 8 | 114.1 | 110.3 | 3.8 | 8532 | 79 | bit-identical |
