#!/usr/bin/env python3
"""Copy a small subset of the ARCO store to a local Zarr v2 directory (scenario (e): network vs CPU).

    python benchmarks/zarr/make_local_copy.py [--hours-2d 48] [--hours-3d 3]

Uses gribtoarrow's own store layer (``HttpStore.get_many``) to download the files, and writes them unchanged under
``$ZARR_BENCH_DIR/arco_local`` (the layout of Zarr v2 on a file system: ``.zmetadata``, ``<array>/.zarray`` and the chunk
files ``<array>/<t>.<y>.<x>``).  Copied: all metadata, every coordinate array whole (time, latitude, longitude, level),
the first ``--hours-2d`` hourly chunks of ``2m_temperature`` and the first ``--hours-3d`` of ``temperature``, from
2020-01-01 00 UTC.  Every other array is listed in the metadata but has no chunks (reads give fill values).
"""
from __future__ import annotations

import argparse
import itertools
import json
import math
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from zbench_common import ARCO_URL, LOCAL_COPY, START, hour_index  # noqa: E402


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--hours-2d", type=int, default=48)
    p.add_argument("--hours-3d", type=int, default=3)
    a = p.parse_args()
    from gribtoarrow._stores import HttpStore
    store = HttpStore(ARCO_URL, max_workers=16)
    meta_bytes = store.get(".zmetadata")
    meta = json.loads(meta_bytes)["metadata"]
    LOCAL_COPY.mkdir(parents=True, exist_ok=True)
    (LOCAL_COPY / ".zmetadata").write_bytes(meta_bytes)
    for key, value in meta.items():  # .zgroup, .zattrs, <array>/.zarray, <array>/.zattrs
        path = LOCAL_COPY / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value))
    keys: list[str] = []
    for name in ("time", "latitude", "longitude", "level"):
        z = meta[f"{name}/.zarray"]
        grid = [math.ceil(s / c) for s, c in zip(z["shape"], z["chunks"])]
        keys += [f"{name}/" + ".".join(map(str, idx)) for idx in itertools.product(*(range(g) for g in grid))]
    t0 = hour_index(START)
    keys += [f"2m_temperature/{t0 + i}.0.0" for i in range(a.hours_2d)]
    keys += [f"temperature/{t0 + i}.0.0.0" for i in range(a.hours_3d)]
    print(f"{len(keys)} chunk files", flush=True)
    done = 0
    for lo in range(0, len(keys), 16):
        batch = keys[lo:lo + 16]
        for key, data in zip(batch, store.get_many([(k, None, None) for k in batch])):
            assert data is not None, key
            (LOCAL_COPY / key).write_bytes(data)
            done += len(data)
    print(f"copied {done / 1e6:.1f} MB to {LOCAL_COPY}")


if __name__ == "__main__":
    main()
