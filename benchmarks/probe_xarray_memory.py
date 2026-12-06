#!/usr/bin/env python3
"""Where does xarray + cfgrib spend its memory and time while only OPENING a file?  (RESULTS.md, "xarray: chunks and memory")

    python benchmarks/probe_xarray_memory.py --dataset hrrr [--trace]  > results/parallel/xr_memory_<ds>.json

Phases (RSS and wall after each): cfgrib file index (open_fileindex) | open_variable_datasets (one xr.open_dataset per
paramId: builds the hypercube index, coordinate arrays, 2-D lat/lon) | open_datasets merge | chunk().  Also: how many
2-D lat/lon arrays exist and their bytes, how many hypercube slices are not backed by any message ("invented"), and with
--trace the top allocation sites (tracemalloc, which sees numpy buffers) at the peak of the open."""
from __future__ import annotations

import argparse
import json
import sys
import time
import tracemalloc
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import DATASETS, setup_eccodes_env  # noqa: E402

setup_eccodes_env()
import numpy as np  # noqa: E402
import psutil  # noqa: E402

import cfgrib  # noqa: E402
from cfgrib import messages, xarray_store  # noqa: E402
import tool_xarray as X  # noqa: E402


def rss():
    return psutil.Process().memory_info().rss / 2**20


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True)
    ap.add_argument("--trace", action="store_true")
    a = ap.parse_args()
    path = str(DATASETS[a.dataset]["path"])
    out = dict(dataset=a.dataset, rss_start_mb=rss())
    if a.trace:
        tracemalloc.start(12)
    t0 = time.perf_counter()
    # phase 1: the file index cfgrib builds before anything else
    stream = messages.FileStream(path, errors="warn")
    from cfgrib.dataset import open_fileindex
    from cfgrib import cfmessage
    index = open_fileindex(stream, computed_keys=cfmessage.COMPUTED_KEYS, indexpath="")
    out["fileindex"] = dict(wall_s=time.perf_counter() - t0, rss_mb=rss(), paramIds=len(index["paramId"]),
                            messages=len(index.offsets) if hasattr(index, "offsets") else None)
    t1 = time.perf_counter()
    vds = xarray_store.open_variable_datasets(path, backend_kwargs=dict(X.BACKEND, squeeze=False))
    out["variable_datasets"] = dict(wall_s=time.perf_counter() - t1, rss_mb=rss(), n=len(vds))
    t2 = time.perf_counter()
    dss = X.open_all(path)
    out["open_datasets_total_second_pass"] = dict(wall_s=time.perf_counter() - t2, rss_mb=rss(), n=len(dss))
    # what is in memory now
    ll2d = coord_bytes = slices = 0
    real = 0
    nan_slices = 0
    for d in dss:
        for name, da in d.data_vars.items():
            for c in ("latitude", "longitude"):
                if c in da.coords and da.coords[c].ndim == 2:
                    ll2d += 1
                    coord_bytes += da.coords[c].nbytes
            other = [x for x in da.dims if x not in X.SPATIAL]
            slices += int(np.prod([da.sizes[x] for x in other] or [1]))
    out["hypercubes"] = dict(datasets=len(dss), variables=sum(len(d.data_vars) for d in dss), slices=slices,
                             coords_2d_latlon_arrays=ll2d, coords_2d_latlon_MB=coord_bytes / 2**20,
                             nan_only_or_invented_slices_estimate=None)
    # slices that no message backs: compare with the number of messages in the file
    from gribtoarrow import GribReader
    nmsg = sum(1 for _ in GribReader(path))
    out["file_messages"] = nmsg
    out["hypercubes"]["slices_minus_file_messages"] = slices - nmsg
    # are the data arrays loaded?  (lazy backend arrays should hold no data)
    out["loaded_nbytes_in_dataset_vars_MB"] = sum(
        da.variable._in_memory * da.nbytes for d in dss for da in d.data_vars.values()) / 2**20
    out["rss_after_all_mb"] = rss()
    if a.trace:
        cur, peak = tracemalloc.get_traced_memory()
        out["tracemalloc"] = dict(current_mb=cur / 2**20, peak_mb=peak / 2**20)
        snap = tracemalloc.take_snapshot()
        out["top_sites"] = [dict(mb=s.size / 2**20, count=s.count, where=[str(f) for f in s.traceback[:4]])
                            for s in snap.statistics("traceback")[:8]]
    print(json.dumps(out, indent=1, default=str))


if __name__ == "__main__":
    main()
