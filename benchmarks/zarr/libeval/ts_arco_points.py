"""Reference timing: TensorStore Python reading ARCO-ERA5 2m_temperature at N points x H hours.

Run in a scratch venv with `tensorstore` + numpy:  python ts_arco_points.py [hours] [npoints]
Timings are indicative only (shared network). Chunks are 1 hour x full globe (~2.3 MB compressed),
so H hours touch H chunks regardless of N.
"""
import sys
import time

import numpy as np
import tensorstore as ts

H = int(sys.argv[1]) if len(sys.argv) > 1 else 24
N = int(sys.argv[2]) if len(sys.argv) > 2 else 100
URL = "https://storage.googleapis.com/gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3/2m_temperature/"
T0 = ((2020 - 1900) * 365 + 29) * 24  # ~2020-01-01 in hours since 1900 (29 leap days)

t = time.perf_counter()
store = ts.open({"driver": "zarr", "kvstore": URL}, read=True).result()
t_open = time.perf_counter() - t
rng = np.random.default_rng(1)
ilat = rng.integers(0, 721, N)
ilon = rng.integers(0, 1440, N)

t = time.perf_counter()
res = store.vindex[T0:T0 + H, ilat, ilon].read().result()  # vectorised: one read, chunks shared
t_read = time.perf_counter() - t
print(f"open {t_open:.2f}s  read {N} pts x {H} h: {t_read:.2f}s  shape {res.shape}  "
      f"chunks fetched {H} (~{H * 2.34:.0f} MB compressed)  checksum {float(np.nansum(res)):.3f}")
