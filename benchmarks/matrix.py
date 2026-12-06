#!/usr/bin/env python3
"""Run the whole benchmark matrix (every config in a fresh subprocess, warm-up + timed runs) and write
benchmarks/results/<timestamp>.json.   python benchmarks/matrix.py [--resume results/x.json] [--only gfs,multi]
Configs that are infeasible (eccodes nearest search is O(locations x grid points), ~6 ms per location on a GFS
message and ~315 ms on an HRRR message) are capped with max_messages or skipped; see PLAN and RESULTS.md."""
from __future__ import annotations

import argparse
import json
import platform
import subprocess
import sys
import time
from argparse import Namespace
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import run as R  # noqa: E402

BASIC = [(ds, sc, tool) for ds in ("gfs", "hrrr", "multi", "mixed") for sc in ("metadata", "decode", "filtered")
         for tool in ("gribtoarrow", "eccodes", "xarray")]


def plan():
    P = []   # (dataset, scenario, tool, n, max_messages)
    for ds, sc, tool in BASIC:
        P.append((ds, sc, tool, 0, 0))
    allp = ("gribtoarrow", "eccodes", "eccodes_reuse", "xarray")
    # n -> (tools, naive-eccodes max_messages)
    pts = {
        "gfs": {10: (allp, 0), 1000: (allp, 2), 100000: (("gribtoarrow", "eccodes_reuse", "xarray"), 0)},
        "hrrr": {10: (allp, 3), 1000: (("gribtoarrow", "eccodes_reuse", "xarray"), 0), 100000: (("xarray",), 0)},
        "multi": {10: (allp, 0), 1000: (allp, 0), 100000: (allp, 3)},
        "mixed": {10: (allp, 0)},
    }
    slow = []
    for ds, d in pts.items():
        for n, (tools, mm) in d.items():
            for tool in tools:
                e = (ds, "points", tool, n, mm if tool == "eccodes" else 0)
                (slow if (ds == "gfs" and n == 100000 and tool != "xarray") or (ds == "hrrr" and n == 1000 and tool != "xarray")
                 else P).append(e)
    for ds, n in (("gfs", 1000), ("hrrr", 10), ("multi", 1000)):
        for tool in ("gribtoarrow", "eccodes", "eccodes_reuse"):
            P.append((ds, "cache", tool, n, 3 if tool == "eccodes" else 0))
    return P + slow


def plan_run2():
    """Run 2: gribtoarrow rebuilt from the fixed branch.  Everything gribtoarrow does is re-run; eccodes / xarray
    are re-run in the same session wherever that is feasible.  Left out (carried over from run 1, see RESULTS.md):
    naive eccodes points/cache, xarray on the mixed file, and the two multi-minute eccodes_reuse points runs."""
    P = []
    for ds in ("gfs", "hrrr", "multi", "mixed"):
        for sc in ("metadata", "decode", "filtered"):
            for tool in ("gribtoarrow", "eccodes") + (() if ds == "mixed" else ("xarray",)):
                P.append((ds, sc, tool, 0, 0))
    pts = {"gfs": (10, 1000, 100000), "hrrr": (10, 1000, 100000), "multi": (10, 1000, 100000), "mixed": (10, 1000, 100000)}
    skip_reuse = {("gfs", 100000), ("hrrr", 1000), ("hrrr", 100000), ("mixed", 100000)}
    for ds, ns in pts.items():
        for n in ns:
            P.append((ds, "points", "gribtoarrow", n, 0))
            if (ds, n) not in skip_reuse:
                P.append((ds, "points", "eccodes_reuse", n, 0))
            if ds != "mixed":
                P.append((ds, "points", "xarray", n, 0))
    for ds, n in (("gfs", 1000), ("hrrr", 10), ("multi", 1000)):
        for tool in ("gribtoarrow", "eccodes_reuse"):
            P.append((ds, "cache", tool, n, 0))
    for n in (10, 1000, 100000):
        P.append(("mixed", "points", "xarray", n, 0))   # slow (cfgrib opens the mixed file in ~110 s, 5 GB): last
    return P


def machine():
    import os
    info = dict(platform=platform.platform(), python=sys.version, machine=platform.machine())
    info["gribtoarrow_commit"] = os.environ.get("GTA_COMMIT")
    try:
        info["cpu"] = subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True).stdout.strip()
        info["cores"] = int(subprocess.run(["sysctl", "-n", "hw.ncpu"], capture_output=True, text=True).stdout)
        info["ram_gb"] = int(subprocess.run(["sysctl", "-n", "hw.memsize"], capture_output=True, text=True).stdout) / 2**30
    except Exception:
        import os
        info["cores"] = os.cpu_count()
    return info


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--resume")
    ap.add_argument("--only", help="comma separated datasets")
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--warmup", type=int, default=1)
    ap.add_argument("--slow-limit", type=float, default=120.0)
    ap.add_argument("--plan", default="run1", choices=("run1", "run2"))
    a = ap.parse_args()
    path = Path(a.resume) if a.resume else HERE / "results" / (time.strftime("%Y%m%d-%H%M%S") + ".json")
    doc = json.loads(path.read_text()) if a.resume else dict(machine=machine(), started=time.ctime(), entries=[])
    done = {(e["dataset"], e["scenario"], e["tool"], e["n"] or 0) for e in doc["entries"] if e["status"] == "ok"}
    only = set(a.only.split(",")) if a.only else None
    for ds, sc, tool, n, mm in (plan_run2() if a.plan == "run2" else plan()):
        if only and ds not in only:
            continue
        if (ds, sc, tool, n) in done:
            continue
        ns = Namespace(dataset=ds, scenario=sc, tool=tool, n=n, max_messages=mm, runs=a.runs, warmup=a.warmup,
                       slow_limit=a.slow_limit)
        t0 = time.time()
        print(f"[{time.strftime('%H:%M:%S')}] {ds} {sc} {tool} n={n} max_messages={mm}", flush=True)
        e = R.run_config(ns, timeout=3000)
        e["n"] = e.get("n") or 0
        doc["entries"] = [x for x in doc["entries"] if (x["dataset"], x["scenario"], x["tool"], x["n"] or 0) != (ds, sc, tool, n)]
        doc["entries"].append(e)
        path.write_text(json.dumps(doc, indent=1))
        w = e.get("wall_s")
        print(f"   -> {e['status']} {round(w['median'], 2) if isinstance(w, dict) else w}s ({time.time() - t0:.0f}s total)", flush=True)
    doc["finished"] = time.ctime()
    path.write_text(json.dumps(doc, indent=1))
    print("results:", path)


if __name__ == "__main__":
    main()
