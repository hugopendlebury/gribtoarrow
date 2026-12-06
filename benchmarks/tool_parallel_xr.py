"""xarray + cfgrib + dask: parallel runs and the chunk experiments (see tool_parallel.py)."""
from __future__ import annotations

import contextlib
import time

import dask
import numpy as np

import tool_xarray as X
from common import DATASETS, Timers, long_table
from tool_parallel import write_part

SPATIAL = X.SPATIAL


def chunk_per_message(ds):
    """One GRIB message per chunk: every non-spatial dim 1, the spatial dims whole."""
    return ds.chunk({d: 1 for d in ds.dims if d not in SPATIAL})


def patch_open(variant):
    """Make tool_xarray.open_all return chunked datasets. variant: eager | auto (chunks={}) | permsg"""
    orig = X.open_all

    def open_all(path, **kw):
        if variant == "auto":
            return orig(path, chunks={}, **kw)
        dss = orig(path, **kw)
        return [chunk_per_message(d) for d in dss] if variant == "permsg" else dss
    X.open_all = open_all


@contextlib.contextmanager
def scheduler(kind, w):
    """sync | threads | dist (LocalCluster, w single-threaded worker processes)."""
    if kind == "dist":
        from dask.distributed import Client, LocalCluster
        cluster = LocalCluster(n_workers=w, threads_per_worker=1, processes=True, memory_limit=0,
                               dashboard_address=None)
        client = Client(cluster)
        try:
            yield client
        finally:
            client.close()
            cluster.close()
    elif kind == "threads":
        with dask.config.set(scheduler="threads", num_workers=w):
            yield None
    else:
        with dask.config.set(scheduler="synchronous"):
            yield None


def _xr_part(sl, meta, path):
    lat, lon, val = X._flat(sl)
    tbl = long_table(meta, lat, lon, val)
    write_part(path, tbl)
    return len(tbl)


def xr_decode_parts(ds, outdir, t: Timers, kind, w):
    """One dask.delayed per message: (lazy chunk read -> flatten -> long table -> part file).  Output: a directory."""
    pred = DATASETS[ds]["decode_pred"]
    outdir.mkdir(parents=True, exist_ok=True)
    with t.phase("open"):
        dss = [chunk_per_message(d) for d in X.open_all(DATASETS[ds]["path"])]
    tasks = []
    with t.phase("graph"):
        for meta, getter in X.iter_messages(dss):
            if not pred(*(meta[k] for k in ("shortName", "paramId", "typeOfLevel", "level", "step"))):
                continue
            tasks.append(dask.delayed(_xr_part)(getter(), meta, str(outdir / f"part-{len(tasks):05d}.parquet")))
    with t.phase("compute"):
        with scheduler(kind, w) as client:
            rows = client.gather(client.compute(tasks)) if client else dask.compute(*tasks)
    return dict(rows=int(sum(rows)), messages=len(tasks), tasks=len(tasks))


def xr_points(ds, lat, lon, out, t: Timers, kind, w, variant="permsg"):
    patch_open(variant)
    with scheduler(kind, w):
        return X.points(ds, lat, lon, out, t)


def xrc_decode(ds, out, t: Timers, variant, kind, w):
    patch_open(variant)
    with scheduler(kind, w):
        return X.decode(ds, out, t)


def graph_stats(dss):
    n_chunks = n_tasks = 0
    for d in dss:
        for da in d.data_vars.values():
            if hasattr(da.data, "npartitions"):
                n_chunks += da.data.npartitions
                n_tasks += len(da.data.__dask_graph__())
    return n_chunks, n_tasks


def xrc_info(ds, variant, t: Timers):
    """Open only; describe the chunking (chunk counts, graph size, chunk shapes of the first variables)."""
    path = DATASETS[ds]["path"]
    if variant == "literal":
        return xrc_literal(ds, t)
    with t.phase("open"):
        if variant == "auto":
            dss = X.open_all(path, chunks={})
        elif variant == "permsg":
            dss = [chunk_per_message(d) for d in X.open_all(path)]
        else:
            dss = X.open_all(path)
    n_chunks, n_tasks = graph_stats(dss)
    shapes = {}
    for d in dss[:3]:
        for name, da in list(d.data_vars.items())[:1]:
            shapes[name] = dict(dims=list(da.dims), shape=list(da.shape),
                                chunks=[list(c)[:3] for c in da.chunks] if da.chunks else None)
    slices = sum(int(np.prod([da.sizes[x] for x in da.dims if x not in SPATIAL] or [1]))
                 for d in dss for da in d.data_vars.values())
    return dict(datasets=len(dss), variables=sum(len(d.data_vars) for d in dss), message_slices=slices, chunks=n_chunks,
                graph_tasks=n_tasks, example=shapes)


def xrc_dataframe(ds, t: Timers, variant="permsg", kind="threads", w=8):
    """Naive ds.to_dataframe() on the chunked datasets (materialises everything in pandas)."""
    patch_open(variant)
    rows = 0
    with scheduler(kind, w):
        dss = X.open_all(DATASETS[ds]["path"])
        with t.phase("to_dataframe"):
            for d in dss:
                rows += len(d.to_dataframe())
    return dict(rows=rows)


def xrc_literal(ds, t: Timers):
    """chunks=1 means size 1 in EVERY dim, i.e. one chunk per grid POINT per message.  Do not build it for real:
    count the chunks from the shapes, then build and run a tiny 4 x 4 spatial window (all other dims whole) to measure the
    per-chunk cost and extrapolate."""
    with t.phase("open"):
        dss = X.open_all(DATASETS[ds]["path"])
    total = sum(int(np.prod(da.shape)) for d in dss for da in d.data_vars.values())
    da = next(da for d in dss for da in d.data_vars.values())
    sp = [x for x in da.dims if x in SPATIAL]
    win = da.isel({x: slice(0, 4) for x in sp})
    with t.phase("window_graph"):
        lazy = win.chunk(1)
        n = lazy.data.npartitions
        tasks = len(lazy.data.__dask_graph__())
    with t.phase("window_compute"):
        with dask.config.set(scheduler="threads", num_workers=8):
            lazy.compute()
    g, c = t.wall["window_graph"], t.wall["window_compute"]
    return dict(total_chunks_if_literal=total, window_chunks=n, window_tasks=tasks, window_graph_s=g,
                window_compute_s=c, extrapolated_graph_s=g / n * total, extrapolated_compute_s=c / n * total,
                bytes_per_chunk_in_float64=8)
