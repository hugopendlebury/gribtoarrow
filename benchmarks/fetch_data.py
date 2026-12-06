#!/usr/bin/env python3
"""Download the benchmark GRIB files from the NOAA open data buckets (no auth needed).

GFS 0.25 deg: only a subset of messages is fetched, using the .idx sidecar plus HTTP Range requests, and
the messages are concatenated (GRIB is concatenable) into one assembled file.
HRRR CONUS 3 km: the complete f00 surface file (~135 MB).

Dates and cycles are pinned below.  NOAA keeps these buckets for a limited time; if the pinned date has
expired, change DATE and re-run (the manifest records the sha256 of what you actually got).

Everything is fetched with `curl -fsSL` (TLS verified); downloaded bytes are treated as data only:
each range is checked to start with GRIB and end with 7777 and to have the length the .idx promises.
Output: benchmarks/data/{gfs_subset.grib2, hrrr_f00.grib2, manifest.json}   (git ignored)
"""
from __future__ import annotations

import hashlib
import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

DATA = Path(__file__).resolve().parent / "data"
DATE = "20261201"
CYCLE = "00"
GFS_BASE = f"https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.{DATE}/{CYCLE}/atmos"
HRRR_BASE = f"https://noaa-hrrr-bdp-pds.s3.amazonaws.com/hrrr.{DATE}/conus"

GFS_STEPS = [0, 3, 6, 12, 18, 24]
GFS_LEVELS_MB = [1000, 850, 700, 500, 250]
# (idx variable, idx level string) pairs; exact matches (note ":TMP:2 mb:" would be isobaric 2 hPa)
GFS_WANTED = (
    [(v, f"{lv} mb") for v in ("TMP", "UGRD", "VGRD", "HGT") for lv in GFS_LEVELS_MB]
    + [("TMP", "2 m above ground"), ("UGRD", "10 m above ground"), ("VGRD", "10 m above ground")]
    + [("PRMSL", "mean sea level"), ("APCP", "surface")]
)


def curl(url: str, rng: str | None = None) -> bytes:
    cmd = ["curl", "-fsSL", "--retry", "3"]
    if rng:
        cmd += ["--range", rng]
    return subprocess.run(cmd + [url], check=True, capture_output=True).stdout


def parse_idx(text: str):
    rows = []
    for line in text.splitlines():
        p = line.split(":")
        rows.append({"n": int(p[0]), "offset": int(p[1]), "var": p[3], "level": p[4], "fcst": p[5]})
    return rows


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def fetch_range(args):
    url, start, end = args
    rng = f"{start}-{end - 1}" if end is not None else f"{start}-"
    data = curl(url, rng)
    if data[:4] != b"GRIB" or data[-4:] != b"7777":
        raise RuntimeError(f"{url} {rng}: not a complete GRIB message")
    if end is not None and len(data) != end - start:
        raise RuntimeError(f"{url} {rng}: got {len(data)} bytes")
    return data


def build_gfs(out: Path, manifest: dict):
    parts, selected = [], []
    for step in GFS_STEPS:
        url = f"{GFS_BASE}/gfs.t{CYCLE}z.pgrb2.0p25.f{step:03d}"
        rows = parse_idx(curl(url + ".idx").decode())
        for i, r in enumerate(rows):
            if (r["var"], r["level"]) in GFS_WANTED:
                end = rows[i + 1]["offset"] if i + 1 < len(rows) else None
                parts.append((url, r["offset"], end))
                selected.append(f"f{step:03d}:{r['var']}:{r['level']}:{r['fcst']}")
    with ThreadPoolExecutor(8) as ex:
        chunks = list(ex.map(fetch_range, parts))  # map keeps order
    with open(out, "wb") as f:
        for c in chunks:
            f.write(c)
    manifest["gfs_subset.grib2"] = {
        "source": f"{GFS_BASE}/gfs.t{CYCLE}z.pgrb2.0p25.fNNN (idx + Range requests)",
        "steps": GFS_STEPS, "messages": len(chunks), "bytes": out.stat().st_size,
        "sha256": sha256(out), "selection": selected,
    }


def build_hrrr(out: Path, manifest: dict):
    url = f"{HRRR_BASE}/hrrr.t{CYCLE}z.wrfsfcf00.grib2"
    subprocess.run(["curl", "-fsSL", "--retry", "3", "-o", str(out), url], check=True)
    with open(out, "rb") as f:
        assert f.read(4) == b"GRIB"
    manifest["hrrr_f00.grib2"] = {
        "source": url, "bytes": out.stat().st_size, "sha256": sha256(out),
    }


def main():
    DATA.mkdir(exist_ok=True)
    mpath = DATA / "manifest.json"
    manifest = json.loads(mpath.read_text()) if mpath.exists() else {}
    manifest.update({"date": DATE, "cycle": CYCLE})
    force = "--force" in sys.argv
    for name, fn in (("gfs_subset.grib2", build_gfs), ("hrrr_f00.grib2", build_hrrr)):
        out = DATA / name
        if out.exists() and not force:
            print(f"{name}: exists, skipping (use --force)")
            continue
        print(f"building {name} ...")
        fn(out, manifest)
        print(f"  {out.stat().st_size / 1e6:.1f} MB sha256={manifest[name]['sha256'][:16]}...")
    mpath.write_text(json.dumps(manifest, indent=1))
    print("manifest:", mpath)


if __name__ == "__main__":
    main()
