#!/usr/bin/env python3
"""Remote subsetting benchmark: gribtoarrow `GribReader.from_url` vs Herbie (+ xarray / cfgrib).

    ECCODES_DIR=<prefix> python benchmarks/remote_bench.py --date 2026-12-06 --cycle 0 --runs 5

Every run is a fresh process (`--worker`); the tools are interleaved per scenario / variant (ABAB...); the Herbie cache
directory (benchmarks/data/herbie_cache) is emptied before every run. Tools:

  gta          GribReader.from_url(url, where=regex).to_table()           (default number of decoding threads)
  gta_w1       the same with max_workers=1 (one decoding thread)
  herbie       Herbie(...).xarray(regex), a loop over the files           (what the Herbie docs show)
  herbie_fast  FastHerbie(...).xarray(regex)                              (scenario S3 only)
  herbie_gta   Herbie(...).download(regex) then GribReader(local subset file).to_table()   (separates transfer from decode)

Variants: `long` (every grid point, long format) and `points` (nearest grid point of 1,000 seeded locations).
Results: results/remote-<timestamp>.json. The tables of the untimed first pass are written to data/remote_out/ (git
ignored) for remote_verify.py.
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

CACHE = HERE / "data" / "herbie_cache"
OUT = HERE / "data" / "remote_out"
TMP = HERE / "results" / "tmp"

RE_T2M = r":TMP:2 m above ground:"
SCENARIOS = {
    "S1": dict(model="gfs", fxx=[0], regex=RE_T2M, desc="GFS 0.25 f000, 2 m TMP (1 message)"),
    "S2": dict(model="gfs", fxx=[0], regex=r":(?:TMP|UGRD|VGRD|HGT):(?:1000|850|500) mb:",
               desc="GFS 0.25 f000, TMP/UGRD/VGRD/HGT at 1000/850/500 mb (12 messages)"),
    "S3": dict(model="gfs", fxx=[0, 3, 6, 9, 12, 15], regex=RE_T2M,
               desc="GFS 0.25 2 m TMP, f000-f015 every 3 h (6 files)"),
    "S4": dict(model="hrrr", fxx=[0], regex=RE_T2M, desc="HRRR conus wrfsfcf00, 2 m TMP (1 message)"),
    "S5": dict(model="hrrr", fxx=[0],
               regex=r":(?:TMP|UGRD|VGRD):(?:850|700|500) mb:|:TMP:2 m above ground:|:(?:UGRD|VGRD):10 m above ground:",
               desc="HRRR f00, TMP/UGRD/VGRD at 850/700/500 mb + TMP 2 m + UGRD/VGRD 10 m (12 messages)"),
}
TOOLS = ("gta", "herbie", "herbie_gta")
ALL_TOOLS = ("gta", "gta_w1", "herbie", "herbie_fast", "herbie_gta")
N_POINTS = 1000


def url_for(model, date, cycle, fxx):
    d = date.replace("-", "")
    if model == "gfs":
        return f"https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.{d}/{cycle:02d}/atmos/gfs.t{cycle:02d}z.pgrb2.0p25.f{fxx:03d}"
    return f"https://noaa-hrrr-bdp-pds.s3.amazonaws.com/hrrr.{d}/conus/hrrr.t{cycle:02d}z.wrfsfcf{fxx:02d}.grib2"


def make_locations(model, n=N_POINTS):
    """Seeded locations. GFS: the benchmark's usual set (incl. pole / antimeridian / 0-meridian points); HRRR: uniform
    inside 30..45 N, 115..80 W (well inside the conus domain)."""
    import numpy as np
    if model == "gfs":
        from common import make_locations as ml
        return ml("gfs", n)
    rng = np.random.default_rng(12345)
    return rng.uniform(30, 45, n), rng.uniform(-115, -80, n)


# ---------------------------------------------------------------------------------------------------------------
# normalised long / points tables (identical columns for every tool)
# ---------------------------------------------------------------------------------------------------------------
def _ident(key, n):
    import pyarrow as pa
    sn, tol, level, step = key
    return {"shortName": pa.repeat(pa.scalar(sn, pa.string()), n), "typeOfLevel": pa.repeat(pa.scalar(tol, pa.string()), n),
            "level": pa.repeat(pa.scalar(float(level), pa.float64()), n),
            "step": pa.repeat(pa.scalar(int(step), pa.int64()), n)}


def long_table(key, lat, lon, value):
    import pyarrow as pa
    cols = _ident(key, len(lat))
    cols.update(lat=pa.array(lat, pa.float64()), lon=pa.array(lon, pa.float64()), value=pa.array(value))
    return pa.table(cols)


def points_table(key, loc, value, nlat, nlon):
    import pyarrow as pa
    cols = _ident(key, len(loc))
    cols.update(loc_id=pa.array(loc, pa.int32()), value=pa.array(value), nearest_lat=pa.array(nlat, pa.float64()),
                nearest_lon=pa.array(nlon, pa.float64()))
    return pa.table(cols)


def normalise_gta(table, variant):
    """Rename the columns of GribReader.to_table to the common schema (not timed)."""
    import pyarrow as pa
    cols = {"shortName": table["shortName"].cast(pa.string()), "typeOfLevel": table["typeOfLevel"].cast(pa.string()),
            "level": table["level"].cast(pa.float64()), "step": table["step"].cast(pa.int64())}
    if variant == "long":
        cols.update(lat=table["Latitudes"], lon=table["Longitudes"], value=table["Values"])
    else:
        cols.update(loc_id=table["surrogate_key"].cast(pa.int32()), value=table["value"],
                    nearest_lat=table["nearestlatitude"], nearest_lon=table["nearestlongitude"])
    return pa.table(cols)


# ---------------------------------------------------------------------------------------------------------------
# instrumentation
# ---------------------------------------------------------------------------------------------------------------
class Stats:
    def __init__(self):
        self.lock = threading.Lock()
        self.http = []
        self.phases = {}

    def add_http(self, kind, nbytes, secs):
        with self.lock:
            self.http.append((kind, int(nbytes), float(secs)))

    def add_phase(self, name, secs):
        with self.lock:
            self.phases[name] = self.phases.get(name, 0.0) + secs

    def phase(self, name):
        stats = self

        class _P:
            def __enter__(s):
                s.t = time.perf_counter()

            def __exit__(s, *a):
                stats.add_phase(name, time.perf_counter() - s.t)
        return _P()

    def summary(self):
        by = {}
        for kind, b, s in self.http:
            d = by.setdefault(kind, dict(n=0, bytes=0, seconds=0.0))
            d["n"] += 1
            d["bytes"] += b
            d["seconds"] += s
        return dict(requests=len(self.http), body_bytes=sum(b for _, b, _ in self.http), by_kind=by)


def _patch_gribtoarrow(st):
    """Count what gribtoarrow's urllib code fetches: the index (index.read_bytes) and every Range GET (_remote._fetch_http)."""
    import gribtoarrow._reader as rd
    import gribtoarrow._remote as rm
    import gribtoarrow.index as ix
    orig_http, orig_read, orig_fetch = rm._fetch_http, ix.read_bytes, rd.fetch_ranges

    def fetch_http(url, offset, length, timeout):
        t = time.perf_counter()
        data = orig_http(url, offset, length, timeout)
        st.add_http("range_get", len(data), time.perf_counter() - t)
        return data

    def read_bytes(*a, **k):
        t = time.perf_counter()
        data = orig_read(*a, **k)
        el = time.perf_counter() - t
        st.add_http("index_get", len(data), el)
        st.add_phase("index_fetch", el)
        return data

    def fetch_ranges(*a, **k):
        t = time.perf_counter()
        r = orig_fetch(*a, **k)
        st.add_phase("transfer", time.perf_counter() - t)
        return r
    rm._fetch_http, ix.read_bytes, rd.fetch_ranges = fetch_http, read_bytes, fetch_ranges


def _patch_requests(st):
    """Count every HTTP request Herbie makes (it uses requests): wrap Session.send."""
    import requests.sessions as rs
    orig = rs.Session.send

    def send(self, request, **kw):
        t = time.perf_counter()
        r = orig(self, request, **kw)
        if kw.get("stream"):
            n = int(r.headers.get("content-length", 0))
        else:
            n = len(r.content)
        kind = request.method.lower() + ("_range" if "Range" in request.headers else "")
        if request.method == "GET" and request.url.endswith(".idx"):
            kind = "index_get"
        st.add_http(kind, n, time.perf_counter() - t)
        return r
    rs.Session.send = send


# ---------------------------------------------------------------------------------------------------------------
# tools
# ---------------------------------------------------------------------------------------------------------------
def run_gta(sc, date, cycle, variant, st, lat, lon, workers):
    import pyarrow as pa
    from gribtoarrow import GribReader
    _patch_gribtoarrow(st)
    locs = pa.table({"lat": pa.array(lat), "lon": pa.array(lon)}) if variant == "points" else None
    tables = []
    for fxx in sc["fxx"]:
        url = url_for(sc["model"], date, cycle, fxx)
        with st.phase("from_url"):                    # index fetch + range transfer
            reader = GribReader.from_url(url, where=sc["regex"])
        if locs is not None:
            reader = reader.with_locations(locs)
        with st.phase("decode"):
            tables.append(reader.to_table(max_workers=workers))
    with st.phase("decode"):
        table = pa.concat_tables(tables) if len(tables) > 1 else tables[0]
    return table, {}


def _herbie_slices(ds):
    import itertools
    import numpy as np
    for name, da in ds.data_vars.items():
        tol = da.attrs.get("GRIB_typeOfLevel", "unknown")
        sn = da.attrs.get("GRIB_shortName", name)
        sp = [d for d in da.dims if d in ("latitude", "longitude", "y", "x")]
        lead = [d for d in da.dims if d not in sp]
        for combo in itertools.product(*[range(da.sizes[d]) for d in lead]):
            s = da.isel(dict(zip(lead, combo)))
            lvl = float(s[tol].values) if tol in s.coords else 0.0
            step = int(np.timedelta64(s["step"].values, "h").astype(int)) if "step" in s.coords else 0
            yield sn, tol, lvl, step, s


def _flatten_lonlat(s):
    import numpy as np
    la, lo = s["latitude"].values, s["longitude"].values
    if la.ndim == 1:
        return np.repeat(la, len(lo)), np.tile(lo, len(la))
    return la.ravel(), lo.ravel()


_TREES = {}


def _xyz(lat_deg, lon_deg):
    import numpy as np
    a, b = np.radians(lat_deg), np.radians(lon_deg)
    return np.column_stack([np.cos(a) * np.cos(b), np.cos(a) * np.sin(b), np.sin(a)])


def _herbie_points(s, lat, lon):
    """Nearest grid point per location. Regular lat/lon (GFS): `.sel(method="nearest")` (longitudes taken modulo 360, which
    is how a user has to call it); 2-D lat/lon (HRRR): a cKDTree over the unit-sphere xyz of the grid, built once."""
    import numpy as np
    import xarray as xr
    from scipy.spatial import cKDTree
    la, lo = s["latitude"].values, s["longitude"].values
    if la.ndim == 1:
        sel = s.sel(latitude=xr.DataArray(lat, dims="p"), longitude=xr.DataArray(np.asarray(lon) % 360.0, dims="p"),
                    method="nearest")
        return np.arange(len(lat)), sel.values, sel["latitude"].values, sel["longitude"].values
    key = la.shape
    if key not in _TREES:
        _TREES[key] = cKDTree(_xyz(la.ravel(), lo.ravel()))
    _, idx = _TREES[key].query(_xyz(lat, lon))
    return np.arange(len(lat)), s.values.ravel()[idx], la.ravel()[idx], lo.ravel()[idx]


def _herbie_obj(sc, date, cycle, fxx):
    from herbie import Herbie
    kw = dict(product="pgrb2.0p25") if sc["model"] == "gfs" else dict(product="sfc")
    return Herbie(f"{date} {cycle:02d}:00", model=sc["model"], fxx=fxx, save_dir=CACHE, verbose=False, **kw)


def _convert_herbie(dss, variant, st, lat, lon):
    import pyarrow as pa
    tables = []
    with st.phase("convert"):
        for ds in dss:
            for sn, tol, lvl, step, s in _herbie_slices(ds):
                key = (sn, tol, lvl, step)
                if variant == "long":
                    la, lo = _flatten_lonlat(s)
                    tables.append(long_table(key, la, lo, s.values.ravel()))
                else:
                    loc, v, nla, nlo = _herbie_points(s, lat, lon)
                    tables.append(points_table(key, loc, v, nla, nlo))
        return pa.concat_tables(tables)


def run_herbie(sc, date, cycle, variant, st, lat, lon, extra):
    _patch_requests(st)
    dss = []
    open_total = 0.0
    for fxx in sc["fxx"]:
        with st.phase("herbie_init"):                 # existence checks (HEAD of the file and of the .idx)
            H = _herbie_obj(sc, date, cycle, fxx)
        extra.setdefault("herbie_grib", []).append(str(H.grib))
        with st.phase("index"):                       # GET + parse of the .idx, regex match
            H.inventory(sc["regex"])
        orig_dl, dl = H.download, {"t": 0.0}

        def timed_download(*a, _o=orig_dl, _dl=dl, **k):
            t = time.perf_counter()
            p = _o(*a, **k)
            el = time.perf_counter() - t
            _dl["t"] += el
            st.add_phase("transfer", el)
            extra.setdefault("subset_file_bytes", []).append(Path(p).stat().st_size)
            return p
        H.download = timed_download
        t = time.perf_counter()
        res = H.xarray(sc["regex"])
        open_total += time.perf_counter() - t - dl["t"]
        dss.extend(res if isinstance(res, list) else [res])
    st.add_phase("open_load", open_total)             # cfgrib open + load (+ Herbie's own bookkeeping)
    return _convert_herbie(dss, variant, st, lat, lon), extra


def run_herbie_fast(sc, date, cycle, variant, st, lat, lon, extra):
    from herbie import FastHerbie
    _patch_requests(st)
    kw = dict(product="pgrb2.0p25") if sc["model"] == "gfs" else dict(product="sfc")
    t = time.perf_counter()
    FH = FastHerbie([f"{date} {cycle:02d}:00"], model=sc["model"], fxx=sc["fxx"], save_dir=CACHE, verbose=False, **kw)
    st.add_phase("herbie_init", time.perf_counter() - t)
    t = time.perf_counter()
    res = FH.xarray(sc["regex"])                      # downloads (threads), opens with cfgrib, concatenates
    st.add_phase("download_open_load", time.perf_counter() - t)
    return _convert_herbie(res if isinstance(res, list) else [res], variant, st, lat, lon), extra


def run_herbie_gta(sc, date, cycle, variant, st, lat, lon, extra):
    import pyarrow as pa
    from gribtoarrow import GribReader
    _patch_requests(st)
    tables = []
    locs = pa.table({"lat": pa.array(lat), "lon": pa.array(lon)}) if variant == "points" else None
    for fxx in sc["fxx"]:
        with st.phase("herbie_init"):
            H = _herbie_obj(sc, date, cycle, fxx)
        extra.setdefault("herbie_grib", []).append(str(H.grib))
        with st.phase("index"):
            H.inventory(sc["regex"])
        with st.phase("transfer"):
            p = H.download(sc["regex"])
        extra.setdefault("subset_file_bytes", []).append(Path(p).stat().st_size)
        reader = GribReader(str(p))
        if locs is not None:
            reader = reader.with_locations(locs)
        with st.phase("decode"):
            tables.append(reader.to_table())
    with st.phase("decode"):
        table = pa.concat_tables(tables) if len(tables) > 1 else tables[0]
    return table, extra


def worker(a):
    from common import setup_eccodes_env
    setup_eccodes_env()
    import pyarrow.parquet as pq
    sc = SCENARIOS[a.scenario]
    st = Stats()
    lat, lon = make_locations(sc["model"]) if a.variant == "points" else (None, None)
    extra = {}
    t0 = time.perf_counter()
    gta = a.tool in ("gta", "gta_w1", "herbie_gta")
    if a.tool in ("gta", "gta_w1"):
        table, extra = run_gta(sc, a.date, a.cycle, a.variant, st, lat, lon, 1 if a.tool == "gta_w1" else None)
    elif a.tool == "herbie":
        table, extra = run_herbie(sc, a.date, a.cycle, a.variant, st, lat, lon, extra)
    elif a.tool == "herbie_fast":
        table, extra = run_herbie_fast(sc, a.date, a.cycle, a.variant, st, lat, lon, extra)
    else:
        table, extra = run_herbie_gta(sc, a.date, a.cycle, a.variant, st, lat, lon, extra)
    wall = time.perf_counter() - t0
    if gta:
        table = normalise_gta(table, a.variant)
    kc = ["shortName", "typeOfLevel", "level", "step"]
    keys = sorted([d[c] for c in kc] for d in table.select(kc).group_by(kc).aggregate([]).to_pylist())
    rec = dict(work_wall_s=wall, phases_s=dict(st.phases), http=st.summary(), rows=table.num_rows, messages=len(keys),
               keys=keys, extra=extra, finished_at=time.strftime("%H:%M:%S"))
    if a.save:
        p = OUT / f"{a.tool}_{a.scenario}_{a.variant}.parquet"
        p.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(table, p, compression="zstd", compression_level=3)
    Path(a.result).write_text(json.dumps(rec, default=str))


# ---------------------------------------------------------------------------------------------------------------
# driver
# ---------------------------------------------------------------------------------------------------------------
def rss_bytes(ru):
    return ru.ru_maxrss if sys.platform == "darwin" else ru.ru_maxrss * 1024


def run_once(tool, scenario, variant, date, cycle, save=False, timeout=600):
    shutil.rmtree(CACHE, ignore_errors=True)
    CACHE.mkdir(parents=True, exist_ok=True)
    TMP.mkdir(parents=True, exist_ok=True)
    res = TMP / f"remote_{os.getpid()}_{tool}_{scenario}_{variant}.json"
    cmd = [sys.executable, str(HERE / "remote_bench.py"), "--worker", "--tool", tool, "--scenario", scenario,
           "--variant", variant, "--date", date, "--cycle", str(cycle), "--result", str(res)] + (["--save"] if save else [])
    t0 = time.perf_counter()
    p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    err = []
    th = threading.Thread(target=lambda: err.append(p.stderr.read()), daemon=True)
    th.start()
    deadline, killed = time.time() + timeout, False
    while True:
        pid, status, ru = os.wait4(p.pid, os.WNOHANG)
        if pid:
            break
        if time.time() > deadline:
            p.kill()
            killed = True
            _, status, ru = os.wait4(p.pid, 0)
            break
        time.sleep(0.02)
    th.join(5)
    code = os.waitstatus_to_exitcode(status)
    rec = dict(tool=tool, scenario=scenario, variant=variant, wall_s=time.perf_counter() - t0, cpu_s=ru.ru_utime + ru.ru_stime,
               peak_rss_mb=rss_bytes(ru) / 2**20, exit_code=code, timed_out=killed, started_at=time.strftime("%H:%M:%S"))
    if code != 0 or killed:
        rec["error"] = (err[0] if err else "")[-3000:]
        return rec
    rec.update(json.loads(res.read_text()))
    res.unlink()
    shutil.rmtree(CACHE, ignore_errors=True)
    return rec


def bandwidth(date, cycle, mb=32):
    """Time to first byte of small requests (HEAD of the .idx, fresh connection, median of 5) and the throughput of one
    large ranged GET (32 MB from the middle of the GFS f000 file) - what this link gives one connection."""
    import urllib.request
    url = url_for("gfs", date, cycle, 0)
    heads = []
    for _ in range(5):
        t = time.perf_counter()
        with urllib.request.urlopen(urllib.request.Request(url + ".idx", method="HEAD"), timeout=30) as r:
            r.read()
        heads.append(time.perf_counter() - t)
    t = time.perf_counter()
    req = urllib.request.Request(url, headers={"Range": f"bytes={200_000_000}-{200_000_000 + mb * 2**20 - 1}"})
    with urllib.request.urlopen(req, timeout=120) as r:
        first = r.read(1)
        ttfb = time.perf_counter() - t
        rest = r.read()
    el = time.perf_counter() - t
    n = len(first) + len(rest)
    return dict(at=time.strftime("%H:%M:%S"), mb=n / 2**20, seconds=el, mbit_s=n * 8 / el / 1e6, MB_s=n / el / 2**20,
                ttfb_range_get_s=ttfb, head_idx_median_s=statistics.median(heads))


def machine():
    import importlib.metadata as md
    commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=HERE, capture_output=True, text=True).stdout.strip()
    return dict(platform=platform.platform(), machine=platform.machine(), python=sys.version, cpu_count=os.cpu_count(),
                versions={p: md.version(p) for p in ("gribtoarrow", "herbie-data", "cfgrib", "xarray", "eccodes", "requests",
                                                       "pandas", "pyarrow", "numpy", "scipy", "pyproj")},
                ECCODES_DIR=os.environ.get("ECCODES_DIR"), gribtoarrow_commit=commit,
                start=time.strftime("%Y-%m-%d %H:%M:%S %Z"))


def driver(a):
    path = HERE / "results" / (time.strftime("remote-%Y%m%d-%H%M%S") + ".json")
    scenarios = a.scenarios.split(",")
    doc = dict(machine=machine(), date=a.date, cycle=a.cycle, scenarios={s: SCENARIOS[s] for s in scenarios},
               n_points=N_POINTS, runs=[], verify_runs=[], bandwidth=[])
    combos = [(s, v, t) for s in scenarios for v in a.variants.split(",") for t in a.tools.split(",")
              if not (t == "herbie_fast" and s != "S3")]
    doc["bandwidth"].append(bandwidth(a.date, a.cycle))
    path.write_text(json.dumps(doc, indent=1))
    for s, v, t in combos:     # untimed first pass: warms the DNS / TLS / S3 path and saves the tables for remote_verify.py
        r = run_once(t, s, v, a.date, a.cycle, save=True)
        doc["verify_runs"].append(r)
        print(s, v, t, "first pass", "ERROR" if "error" in r else f"{r['wall_s']:.1f}s", flush=True)
    for rep in range(a.runs):
        for s, v, t in combos:
            failed = []
            for _ in range(3):      # a network error (connection reset, timeout) is retried, and reported in the result
                r = run_once(t, s, v, a.date, a.cycle)
                if "error" not in r:
                    break
                failed.append(dict(started_at=r["started_at"], wall_s=r["wall_s"], error=r["error"][-300:]))
            r["rep"] = rep
            if failed:
                r["failed_attempts"] = failed
            doc["runs"].append(r)
            print(f"rep{rep}", s, v, t, "ERROR" if "error" in r else f"{r['wall_s']:.2f}s {r['peak_rss_mb']:.0f}MB", flush=True)
            path.write_text(json.dumps(doc, indent=1))
        if rep == a.runs - 1 or rep % 2 == 1:
            doc["bandwidth"].append(bandwidth(a.date, a.cycle))
    doc["bandwidth"].append(bandwidth(a.date, a.cycle))
    doc["end"] = time.strftime("%Y-%m-%d %H:%M:%S %Z")
    path.write_text(json.dumps(doc, indent=1))
    shutil.rmtree(CACHE, ignore_errors=True)
    print("results:", path)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--worker", action="store_true", help="internal: run one tool / scenario in this process")
    ap.add_argument("--tool", choices=ALL_TOOLS)
    ap.add_argument("--scenario", choices=list(SCENARIOS))
    ap.add_argument("--variant", choices=("long", "points"))
    ap.add_argument("--date", default="2026-12-06", help="model run date, YYYY-MM-DD (must still be on the NOAA bucket)")
    ap.add_argument("--cycle", type=int, default=0, help="model cycle (hour); the same one for every tool")
    ap.add_argument("--result")
    ap.add_argument("--save", action="store_true")
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--variants", default="long,points")
    ap.add_argument("--scenarios", default=",".join(SCENARIOS))
    ap.add_argument("--tools", default=",".join(TOOLS), help=f"comma separated, from {','.join(ALL_TOOLS)}")
    a = ap.parse_args()
    worker(a) if a.worker else driver(a)


if __name__ == "__main__":
    main()
