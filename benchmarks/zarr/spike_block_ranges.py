"""T0.2 spike: blosc block-range reads vs xarray on Google ARCO-ERA5 (Zarr v2, blosc lz4).

Run with a scratch venv (NOT project deps): blosc2 numpy xarray "zarr<3" fsspec aiohttp requests.

  python spike_block_ranges.py [--runs 3] [--s2-xr-hours N] [--out results/spike_block_ranges.json]

Method (a): own HTTP Range fetches + libblosc2 `blosc2_getitem` via ctypes (python-blosc2 does not expose it).
Method (b): xr.open_zarr(...).isel(vectorised).load(); bytes counted by patching HTTPFileSystem._cat_file.
"""
from __future__ import annotations

import argparse
import ctypes
import glob
import json
import os
import statistics
import struct
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import requests

BASE = "https://storage.googleapis.com/gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3"
NLAT, NLON = 721, 1440
HEAD_GUESS = 1536  # header (16) + 4*nblocks; 3-D chunks need 1192, 2-D 48
WORKERS = 32


# --------------------------------------------------------------------------- libblosc2 via ctypes
def _load_libblosc2():
    import blosc2

    d = os.path.join(os.path.dirname(blosc2.__file__), "lib")
    cands = glob.glob(os.path.join(d, "libblosc2*.dylib")) + glob.glob(os.path.join(d, "libblosc2.so*"))
    lib = ctypes.CDLL(sorted(cands, key=len)[0])
    lib.blosc2_init.restype = None
    lib.blosc2_getitem.argtypes = [ctypes.c_void_p, ctypes.c_int32, ctypes.c_int, ctypes.c_int,
                                   ctypes.c_void_p, ctypes.c_int32]
    lib.blosc2_getitem.restype = ctypes.c_int
    lib.blosc2_init()
    return lib


LIB = _load_libblosc2()


# --------------------------------------------------------------------------- counting HTTP fetcher
class Fetcher:
    def __init__(self):
        self.s = requests.Session()
        ad = requests.adapters.HTTPAdapter(pool_connections=WORKERS, pool_maxsize=WORKERS)
        self.s.mount("https://", ad)
        self.lock = threading.Lock()
        self.requests = 0
        self.bytes = 0

    def get(self, key: str, start: int | None = None, end: int | None = None) -> bytes:
        """[start, end) like a python slice; sent as an inclusive HTTP Range."""
        h = {}
        if start is not None:
            h["Range"] = f"bytes={start}-{end - 1}"
        for attempt in range(5):
            try:
                r = self.s.get(f"{BASE}/{key}", headers=h, timeout=60)
                r.raise_for_status()
                break
            except requests.RequestException:
                if attempt == 4:
                    raise
                time.sleep(1 + attempt)
        b = r.content
        with self.lock:
            self.requests += 1
            self.bytes += len(b)
        return b


def parse_header(h: bytes):
    version, _vlz, flags, typesize = h[0], h[1], h[2], h[3]
    nbytes, blocksize, cbytes = struct.unpack_from("<III", h, 4)
    return dict(version=version, flags=flags, typesize=typesize, nbytes=nbytes, blocksize=blocksize, cbytes=cbytes)


def read_head(f: Fetcher, key: str):
    h = f.get(key, 0, HEAD_GUESS)
    hd = parse_header(h)
    memcpyed = bool(hd["flags"] & 0x2)
    nblocks = -(-hd["nbytes"] // hd["blocksize"])
    need = 16 + 4 * nblocks
    if not memcpyed and need > len(h):  # rare: 2nd request
        h = f.get(key, 0, need)
    bstarts = [] if memcpyed else list(struct.unpack_from(f"<{nblocks}i", h, 16))
    hd.update(nblocks=nblocks, memcpyed=memcpyed, bstarts=bstarts, head=h[:16] if memcpyed else h[:need])
    return hd


def extract_chunk(f: Fetcher, key: str, items: np.ndarray, pool: ThreadPoolExecutor, hcache: dict, stats: dict):
    """Return float32 values at flat element indices `items` of one blosc chunk (only needed blocks fetched)."""
    if key not in hcache:
        hcache[key] = read_head(f, key)
    hd = hcache[key]
    ts, bs, nb = hd["typesize"], hd["blocksize"], hd["nbytes"]
    assert ts == 4 and hd["version"] == 2
    items_per_block = bs // ts
    blk = items // items_per_block
    need = np.unique(blk)
    out = np.empty(len(items), dtype=np.float32)
    stats["flags"].add(hd["flags"])

    if hd["memcpyed"]:
        # uncompressed chunk: raw bytes follow the 16-byte header, no offset table
        raws = {}
        for b in need:
            s = 16 + int(b) * bs
            raws[int(b)] = np.frombuffer(f.get(key, s, min(s + bs, 16 + nb)), dtype=np.float32)
        for i, (it, b) in enumerate(zip(items, blk)):
            out[i] = raws[int(b)][it - int(b) * items_per_block]
        return out

    bstarts = hd["bstarts"]
    # block end = next larger start (bstarts need not be monotonic) or cbytes for the last-stored block
    order = sorted(bstarts)
    nxt = {s: (order[i + 1] if i + 1 < len(order) else hd["cbytes"]) for i, s in enumerate(order)}
    spans = sorted((bstarts[int(b)], nxt[bstarts[int(b)]]) for b in need)
    merged = []
    for s, e in spans:  # merge adjacent (gap 0) ranges
        if merged and s == merged[-1][1]:
            merged[-1][1] = e
        else:
            merged.append([s, e])
    parts = list(pool.map(lambda se: (se[0], f.get(key, se[0], se[1])), merged))
    # zero-filled buffer (lazy pages) with header+offset table and fetched ranges at their true offsets
    buf = np.zeros(hd["cbytes"], dtype=np.uint8)
    buf[: len(hd["head"])] = np.frombuffer(hd["head"], dtype=np.uint8)
    for s, b in parts:
        buf[s: s + len(b)] = np.frombuffer(b, dtype=np.uint8)
    stats["blocks"] += len(need)

    def dec(b: int):
        first = b * items_per_block
        n = min(items_per_block, nb // ts - first)  # last block may be partial
        dst = np.empty(n, dtype=np.float32)
        rc = LIB.blosc2_getitem(buf.ctypes.data, len(buf), first, n, dst.ctypes.data, dst.nbytes)
        if rc != dst.nbytes:
            raise RuntimeError(f"blosc2_getitem rc={rc} block={b}")
        return b, dst

    dec_blocks = dict(pool.map(dec, [int(b) for b in need]))
    for i, (it, b) in enumerate(zip(items, blk)):
        out[i] = dec_blocks[int(b)][it - int(b) * items_per_block]
    return out


def method_a(var, t_idx, flat, ndim):
    f = Fetcher()
    hcache, stats = {}, {"blocks": 0, "flags": set()}
    keyfmt = "{var}/{t}." + ".".join(["0"] * (ndim - 1))
    # chunk-level pool and a separate range/decode pool (avoid nested-pool deadlock)
    with ThreadPoolExecutor(WORKERS) as chunk_pool, ThreadPoolExecutor(WORKERS) as range_pool:
        res = list(chunk_pool.map(
            lambda t: extract_chunk(f, keyfmt.format(var=var, t=t), flat, range_pool, hcache, stats), t_idx))
    f.stats = stats
    return np.stack(res), f


# --------------------------------------------------------------------------- method b (xarray)
class XrCounter:
    """Counts bytes/requests by patching fsspec HTTPFileSystem._cat_file (all zarr GETs go through it)."""

    def __init__(self):
        self.requests = 0
        self.bytes = 0
        self.lock = threading.Lock()
        from fsspec.implementations.http import HTTPFileSystem
        self.cls = HTTPFileSystem
        self.orig = HTTPFileSystem._cat_file
        outer = self

        async def wrapped(self_, url, start=None, end=None, **kw):
            b = await outer.orig(self_, url, start=start, end=end, **kw)
            with outer.lock:
                outer.requests += 1
                outer.bytes += len(b)
            return b
        HTTPFileSystem._cat_file = wrapped

    def reset(self):
        self.requests = self.bytes = 0

    def close(self):
        self.cls._cat_file = self.orig


def method_b(var, t0, nt, lat_i, lon_i, lev_i=None):
    import xarray as xr
    c = XrCounter()
    try:
        t = time.perf_counter()
        ds = xr.open_zarr(BASE, consolidated=True)
        open_s, open_b, open_r = time.perf_counter() - t, c.bytes, c.requests
        c.reset()
        da = ds[var]
        ix = dict(time=slice(t0, t0 + nt),
                  latitude=xr.DataArray(lat_i, dims="point"), longitude=xr.DataArray(lon_i, dims="point"))
        if lev_i is not None:
            ix["level"] = lev_i
        t = time.perf_counter()
        v = da.isel(ix).load()
        sel_s = time.perf_counter() - t
        return v.values, dict(open_s=open_s, open_bytes=open_b, open_requests=open_r,
                              wall_s=sel_s, bytes=c.bytes, requests=c.requests, dims=list(v.dims))
    finally:
        c.close()


# --------------------------------------------------------------------------- main
def compare(a, b):
    a, b = np.asarray(a, np.float32), np.asarray(b, np.float32)
    assert a.shape == b.shape, (a.shape, b.shape)
    mism = int((a.view(np.uint32) != b.view(np.uint32)).sum())
    with np.errstate(invalid="ignore"):
        mad = float(np.nanmax(np.abs(a - b))) if a.size else 0.0
    return dict(n=int(a.size), bit_mismatches=mism, max_abs_diff=mad, bit_identical=mism == 0)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--s1-days", type=int, default=7)
    ap.add_argument("--s2-hours", type=int, default=24)
    ap.add_argument("--s2-xr-hours", type=int, default=3, help="hours xarray runs in scenario 2 (rest extrapolated)")
    ap.add_argument("--out", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "results",
                                                  "spike_block_ranges.json"))
    ap.add_argument("--skip-xr", action="store_true")
    args = ap.parse_args()

    rng = np.random.default_rng(0)
    lat_i = rng.integers(0, NLAT, 100)  # index 0 = +90 (descending)
    lon_i = rng.integers(0, NLON, 100)  # index 0 = 0 deg
    flat2d = lat_i * NLON + lon_i

    f0 = Fetcher()
    from blosc2 import decompress
    # time is hourly "hours since 1900-01-01" in chunks of 67706; read only the chunk holding 2020-01-01
    h2020 = int((np.datetime64("2020-01-01T00") - np.datetime64("1900-01-01T00")) / np.timedelta64(1, "h"))
    tc = h2020 // 67706
    tarr = np.frombuffer(decompress(f0.get(f"time/{tc}")), dtype="<i8")
    levels = np.frombuffer(decompress(f0.get("level/0")), dtype="<i8")
    t0 = tc * 67706 + int(np.searchsorted(tarr, h2020))
    assert tarr[t0 - tc * 67706] == h2020 and t0 == h2020, "time axis not as expected"
    lev_idx = [int(np.where(levels == lv)[0][0]) for lv in (500, 850, 1000)]

    result = dict(store=BASE, points=dict(seed=0, lat_idx=lat_i.tolist(), lon_idx=lon_i.tolist()),
                  t0_index=t0, levels_hpa=[500, 850, 1000], level_idx=lev_idx,
                  blosc_binding="ctypes -> bundled libblosc2 blosc2_getitem (python-blosc2 4.17 does not expose it)",
                  scenarios={})

    def flat_for(levs, n):
        pts = flat2d[:n]
        return pts if levs is None else np.concatenate([lv * NLAT * NLON + pts for lv in levs])

    d7 = 24 * args.s1_days
    scen = [  # npts = first N of the 100 seeded points; xr_runs = repeats for xarray
        dict(name="S1_2m_temperature_100pts_7d", var="2m_temperature", nt=d7, lev=None, npts=100, ndim=3,
             xr_nt=d7, xr_runs=args.runs),
        dict(name="S2_temperature_3levels_100pts_1d", var="temperature", nt=args.s2_hours, lev=lev_idx, npts=100,
             ndim=4, xr_nt=args.s2_xr_hours, xr_runs=args.runs),
        # extra (not requested): fewer points show the block-range gain on 2-D, and the 3-D best case
        dict(name="X1_2m_temperature_1pt_7d", var="2m_temperature", nt=d7, lev=None, npts=1, ndim=3,
             xr_nt=d7, xr_runs=1),
        dict(name="X2_2m_temperature_10pts_7d", var="2m_temperature", nt=d7, lev=None, npts=10, ndim=3,
             xr_nt=d7, xr_runs=1),
        dict(name="X3_temperature_1level_1pt_1d", var="temperature", nt=args.s2_hours, lev=lev_idx[2:], npts=1,
             ndim=4, xr_nt=1, xr_runs=1),
    ]
    for sc in scen:
        sc["flat"] = flat_for(sc["lev"], sc["npts"])
    for sc in scen:
        print("==", sc["name"], flush=True)
        t_idx = list(range(t0, t0 + sc["nt"]))
        runs_a, last = [], None
        for r in range(args.runs):
            t = time.perf_counter()
            vals, f = method_a(sc["var"], t_idx, sc["flat"], sc["ndim"])
            runs_a.append(time.perf_counter() - t)
            last = (vals, f)
            print(f"  a run{r}: {runs_a[-1]:.2f}s bytes={f.bytes} req={f.requests}", flush=True)
        vals_a, fa = last
        shaped = vals_a if sc["lev"] is None else vals_a.reshape(sc["nt"], len(sc["lev"]), sc["npts"])
        entry = dict(chunks=sc["nt"], npts=sc["npts"], levels=sc["lev"],
                     a=dict(wall_s_runs=runs_a, wall_s_median=statistics.median(runs_a), bytes=fa.bytes,
                            requests=fa.requests, blocks_decoded=fa.stats["blocks"],
                            blosc_flags_seen=sorted(fa.stats["flags"]),
                            bytes_method="sum of len(response body); header cache cold at start of each run"))
        if not args.skip_xr:
            runs_b, lastb = [], None
            xr_nt = sc["xr_nt"]
            for r in range(sc["xr_runs"]):
                vb, m = method_b(sc["var"], t0, xr_nt, lat_i[:sc["npts"]], lon_i[:sc["npts"]], sc["lev"])
                runs_b.append(m["wall_s"])
                lastb = (vb, m)
                print(f"  b run{r}: {m['wall_s']:.2f}s bytes={m['bytes']} req={m['requests']} "
                      f"(open {m['open_bytes']}B/{m['open_requests']} req, {m['open_s']:.1f}s) dims={m['dims']}", flush=True)
            vb, m = lastb
            cmp = compare(shaped[:xr_nt], vb)
            scale = sc["nt"] / xr_nt
            entry["b"] = dict(chunks_run=xr_nt, wall_s_runs=runs_b, wall_s_median=statistics.median(runs_b),
                              bytes=m["bytes"], requests=m["requests"], open_bytes=m["open_bytes"],
                              open_requests=m["open_requests"], open_s=m["open_s"],
                              bytes_method="patched fsspec HTTPFileSystem._cat_file; excludes open_zarr (reported separately)",
                              extrapolated_to_chunks=sc["nt"] if scale != 1 else None,
                              extrapolated_bytes=int(m["bytes"] * scale), extrapolated_requests=int(m["requests"] * scale),
                              extrapolated_wall_s=statistics.median(runs_b) * scale)
            entry["compare_first_chunks"] = dict(chunks=xr_nt, **cmp)
            print("  compare:", cmp, flush=True)
        result["scenarios"][sc["name"]] = entry
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    with open(args.out, "w") as fh:
        json.dump(result, fh, indent=1)
    print("wrote", args.out)


if __name__ == "__main__":
    main()
