"""Parallel implementations of the decode / points scenarios for every tool (used by run_parallel.py).

gribtoarrow   gta_map    GribReader.map(fn, max_workers=w); the consumer thread writes ONE Parquet file (row group per message)
              gta_parts  same, but every worker thread writes its message to its own part file (a directory, like dask)
              gta_export         GribReader.to_parquet (the library's own export: a file per worker)
              gta_export_single  the same with single_file=True
eccodes       ecc_thr    ThreadPoolExecutor, the main thread reads the handles, workers decode, consumer writes ONE file
              ecc_proc   ProcessPoolExecutor: offsets scanned once, w contiguous byte chunks, each worker process opens the
                         file, seeks, decodes its chunk into its own Parquet part; the parent merges the parts into ONE file
xarray        xr_thr / xr_dist  cfgrib hypercubes chunked one message per chunk, dask.delayed per message (build + write a
                         part file, a directory); dask threaded scheduler or distributed LocalCluster (processes)
              xrc        chunk experiments (see RESULTS.md, "xarray: chunks and memory")
"""
from __future__ import annotations

import os
import threading
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

import eccodes as ec
import tool_eccodes as E
from common import (DATASETS, Timers, decode_pred_all, haversine_km, long_schema, long_table, parquet_writer, points_schema,
                    points_table)


def _write(w, tbl):
    if tbl is not None:
        w.write_table(tbl, row_group_size=max(len(tbl), 1))
    return 0 if tbl is None else len(tbl)


def write_part(path, tbl):
    pq.write_table(tbl, str(path), compression="zstd", compression_level=3, row_group_size=max(len(tbl), 1))


# ---------------------------------------------------------------------------------------------------------------
# gribtoarrow
# ---------------------------------------------------------------------------------------------------------------
def gta_run(scenario, ds, out, t: Timers, w: int, parts: bool, lat=None, lon=None):
    from gribtoarrow import GribReader
    import tool_gribtoarrow as G
    pred = DATASETS[ds]["decode_pred"]
    schema = long_schema() if scenario == "decode" else points_schema()
    with t.phase("setup"):
        reader = GribReader(str(DATASETS[ds]["path"]))
        if scenario == "points":
            reader = reader.with_locations(G._loc_table(lat, lon))
    if parts:
        out.mkdir(parents=True, exist_ok=True)

    def work(m):
        i = m.get_grib_message_id()
        meta = G._meta(m, i)
        if scenario == "decode":
            if not pred(*(meta[k] for k in ("shortName", "paramId", "typeOfLevel", "level", "step"))):
                return None
            d = m.get_data()
            tbl = long_table(meta, d["Latitudes"], d["Longitudes"], d["Values"])
        else:
            r = m.get_data_with_locations()
            tbl = points_table(meta, r["surrogate_key"], r["value"], r["nearestlatitude"], r["nearestlongitude"],
                               r["distance"])
        if parts:
            write_part(out / f"part-{i:05d}.parquet", tbl)
            return len(tbl)
        return tbl

    n = nm = 0
    wr = None if parts else parquet_writer(out, schema)
    with t.phase("map"):
        for res in reader.map(work, max_workers=w):
            if res is None:
                continue
            if parts:
                n += res
            else:
                n += _write(wr, res)
            nm += 1
    if wr:
        wr.close()
    return dict(rows=n, messages=nm)


def gta_export(scenario, ds, out, t: Timers, w: int, single: bool, lat=None, lon=None):
    """`GribReader.to_parquet`: the same messages, points and values, with the columns of `to_table`."""
    from gribtoarrow import GribReader
    import tool_gribtoarrow as G
    pred = DATASETS[ds]["decode_pred"]
    with t.phase("setup"):
        reader = GribReader(str(DATASETS[ds]["path"]))
        if scenario == "points":
            reader = reader.with_locations(G._loc_table(lat, lon))
        elif pred is not decode_pred_all:
            # the selection of the other tools is a function of several keys, `where` takes one condition per key: this
            # adds the function to the conditions `where` keeps, which are evaluated the same way
            def selected(m):
                meta = G._meta(m, 0)  # once per message: it runs in the reading thread, which every worker waits for
                return pred(*(meta[k] for k in ("shortName", "paramId", "typeOfLevel", "level", "step")))
            reader._predicates.append(selected)
    with t.phase("to_parquet"):
        res = reader.to_parquet(str(out), max_workers=w, single_file=single, compression="zstd", compression_level=3)
    return dict(rows=res.rows, messages=res.messages)


# ---------------------------------------------------------------------------------------------------------------
# eccodes-python
# ---------------------------------------------------------------------------------------------------------------
class PointsState:
    """Nearest index per grid, built by whoever meets the grid first (under a lock when threads share it)."""

    def __init__(self, lat, lon, variant):
        self.lat, self.lon, self.variant = lat, lon, variant
        self.ids = np.arange(len(lat), dtype=np.int32)
        self.cache = {}
        self.lock = threading.Lock()

    def _build(self, h):
        lat, lon = self.lat, self.lon
        mask = E._in_grid(h, lat, lon)
        if not mask.any():
            return mask, np.empty(0), np.empty(0), np.empty(0), np.empty(0, np.int64)
        if self.variant == "reuse":    # eccodes' own nearest search (as the eccodes_reuse tool)
            nlat, nlon, dist, idx, _ = E._nearest(h, lat[mask], lon[mask])
            return mask, nlat, nlon, dist, idx.astype(np.int64)
        from scipy.spatial import cKDTree   # kdtree: lat/lon from eccodes, nearest by cKDTree on the unit sphere
        glat, glon = ec.codes_get_array(h, "latitudes"), ec.codes_get_array(h, "longitudes")

        def xyz(a, b):
            a, b = np.radians(a), np.radians(b)
            return np.column_stack([np.cos(a) * np.cos(b), np.cos(a) * np.sin(b), np.sin(a)])
        _, idx = cKDTree(xyz(glat, glon)).query(xyz(lat[mask], lon[mask]))
        nlat, nlon = glat[idx], glon[idx]
        dist = haversine_km(lat[mask], lon[mask], nlat, nlon, ec.codes_get(h, "radius") / 1000.0)
        return mask, nlat, nlon, dist, idx.astype(np.int64)

    def table(self, h, i):
        meta = E._meta(h, i)
        gk = E._grid_key(h)
        c = self.cache.get(gk)
        if c is None:
            with self.lock:
                c = self.cache.get(gk)
                if c is None:
                    c = self.cache[gk] = self._build(h)
        mask, nlat, nlon, dist, idx = c
        if len(idx) == 0:
            val = np.empty(0)
        elif self.variant == "reuse":
            val = np.asarray(ec.codes_get_double_elements(h, "values", idx.tolist()))
        else:
            val = ec.codes_get_values(h)[idx]
        return points_table(meta, self.ids[mask], E._mask_missing(h, val), nlat, nlon, dist)


def ecc_message_table(scenario, h, i, pred, state):
    if scenario == "points":
        return state.table(h, i)
    meta = E._meta(h, i)
    if not pred(*(meta[k] for k in ("shortName", "paramId", "typeOfLevel", "level", "step"))):
        return None
    lat, lon = ec.codes_get_array(h, "latitudes"), ec.codes_get_array(h, "longitudes")
    return long_table(meta, lat, lon, E._values(h))


def ecc_seq(scenario, ds, out, t, variant, lat=None, lon=None):
    pred = DATASETS[ds]["decode_pred"]
    state = PointsState(lat, lon, variant) if scenario == "points" else None
    wr = parquet_writer(out, long_schema() if scenario == "decode" else points_schema())
    n = nm = 0
    for i, h in E.iter_messages(DATASETS[ds]["path"]):
        with t.phase("build"):
            tbl = ecc_message_table(scenario, h, i, pred, state)
        with t.phase("write"):
            k = _write(wr, tbl)
        n += k
        nm += tbl is not None
    wr.close()
    return dict(rows=n, messages=nm)


def ecc_threads(scenario, ds, out, t, w, variant, lat=None, lon=None):
    pred = DATASETS[ds]["decode_pred"]
    state = PointsState(lat, lon, variant) if scenario == "points" else None
    wr = parquet_writer(out, long_schema() if scenario == "decode" else points_schema())

    def task(i, h):
        try:
            return ecc_message_table(scenario, h, i, pred, state)
        finally:
            ec.codes_release(h)

    n = nm = 0
    ex = ThreadPoolExecutor(max_workers=w)
    pending: deque = deque()
    window = 2 * w
    try:
        with open(DATASETS[ds]["path"], "rb") as f:
            i, done = 0, False
            while True:
                while not done and len(pending) < window:
                    h = ec.codes_grib_new_from_file(f)
                    if h is None:
                        done = True
                        break
                    pending.append(ex.submit(task, i, h))
                    i += 1
                if not pending:
                    break
                tbl = pending.popleft().result()
                n += _write(wr, tbl)
                nm += tbl is not None
    finally:
        ex.shutdown(wait=True, cancel_futures=True)
    wr.close()
    return dict(rows=n, messages=nm)


def scan_offsets(path):
    """(offset, length) of every GRIB message, from the section 0 lengths (no decoding)."""
    out, pos = [], 0
    with open(path, "rb") as f:
        while True:
            f.seek(pos)
            hdr = f.read(16)
            if len(hdr) < 8:
                break
            if hdr[:4] != b"GRIB":
                raise RuntimeError(f"no GRIB marker at {pos}")
            ln = int.from_bytes(hdr[8:16], "big") if hdr[7] == 2 else int.from_bytes(hdr[4:7], "big")
            out.append((pos, ln))
            pos += ln
    return out


def scan_selected(ds, offs):
    """Weights for splitting a decode: the byte size of the messages the predicate selects (0 for the others).
    Header-only handles, one pass over the file (this is part of the timed scan)."""
    pred = DATASETS[ds]["decode_pred"]
    wts = []
    with open(DATASETS[ds]["path"], "rb") as f:
        for _, ln in offs:
            h = ec.codes_grib_new_from_file(f, headers_only=True)
            try:
                keep = pred(*(ec.codes_get(h, k) for k in ("shortName", "paramId", "typeOfLevel", "level", "step")))
            finally:
                ec.codes_release(h)
            wts.append(ln if keep else 0)
    return wts


def split_chunks(offs, w, weights=None):
    """w contiguous chunks of about equal weight (default: byte size): [(first message index, byte offset, count)]."""
    wts = weights if weights is not None else [ln for _, ln in offs]
    total = sum(wts)
    chunks, start, acc = [], 0, 0
    for k in range(1, w + 1):
        target = total * k / w
        end = start
        while end < len(offs) and (acc + wts[end] / 2 <= target or k == w):
            acc += wts[end]
            end += 1
        if end > start:
            chunks.append((start, offs[start][0], end - start))
        start = end
    return chunks


def _ecc_chunk(job):
    """Runs in a worker process."""
    import time
    from common import make_locations
    scenario, ds, variant, n_loc, first, offset, count, part = job
    t0 = time.perf_counter()
    pred = DATASETS[ds]["decode_pred"]
    state = None
    if scenario == "points":
        lat, lon = make_locations(ds, n_loc)
        state = PointsState(lat, lon, variant)
    wr = parquet_writer(Path(part), long_schema() if scenario == "decode" else points_schema())
    n = nm = 0
    with open(DATASETS[ds]["path"], "rb") as f:
        f.seek(offset)
        for k in range(count):
            h = ec.codes_grib_new_from_file(f)
            try:
                tbl = ecc_message_table(scenario, h, first + k, pred, state)
            finally:
                ec.codes_release(h)
            n += _write(wr, tbl)
            nm += tbl is not None
    wr.close()
    return dict(part=part, rows=n, messages=nm, seconds=time.perf_counter() - t0)


def ecc_proc(scenario, ds, out, t, w, variant, n_loc=0):
    from concurrent.futures import ProcessPoolExecutor
    with t.phase("scan"):
        offs = scan_offsets(DATASETS[ds]["path"])
        # decode: balance by the bytes of the SELECTED messages (ECC_SPLIT=naive: plain byte split of the whole file)
        wts = scan_selected(ds, offs) if scenario == "decode" and os.environ.get("ECC_SPLIT") != "naive" else None
        chunks = split_chunks(offs, w, wts)
    pdir = out.parent / (out.stem + "_parts")
    pdir.mkdir(parents=True, exist_ok=True)
    jobs = [(scenario, ds, variant, n_loc, first, off, cnt, str(pdir / f"part-{k}.parquet"))
            for k, (first, off, cnt) in enumerate(chunks)]
    with t.phase("pool"):
        with ProcessPoolExecutor(max_workers=w) as ex:
            res = list(ex.map(_ecc_chunk, jobs))
    wr = parquet_writer(out, long_schema() if scenario == "decode" else points_schema())
    n = nm = 0
    with t.phase("merge"):
        for r in res:
            pf = pq.ParquetFile(r["part"])
            for g in range(pf.num_row_groups):
                tbl = pf.read_row_group(g)
                if len(tbl):
                    wr.write_table(tbl, row_group_size=len(tbl))
            n += r["rows"]
            nm += r["messages"]
    wr.close()
    import shutil
    shutil.rmtree(pdir)
    return dict(rows=n, messages=nm, chunks=len(chunks), worker_seconds=[round(r["seconds"], 2) for r in res])
