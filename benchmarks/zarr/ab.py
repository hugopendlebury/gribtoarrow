#!/usr/bin/env python3
"""A/B comparison of two builds of gribtoarrow (two interpreters), interleaved A, B, A, B ... in one session.

    python benchmarks/zarr/ab.py --a /path/to/main/bin/python --b /path/to/branch/bin/python \
        --scenarios c_scattered c_clustered --source net --runs 3 --label ab_net

Each repetition is a fresh process (as ``run_zarr.py``); only one timed process runs at a time.  The JSON has one entry
per (scenario, side) with all runs and the medians of wall time, peak RSS, bytes and requests.
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import run_zarr  # noqa: E402
from zbench_common import RESULTS, SCENARIOS, machine_info  # noqa: E402


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--a", required=True, help="python of the A side (main)")
    p.add_argument("--b", required=True, help="python of the B side (branch)")
    p.add_argument("--scenarios", nargs="+", required=True)
    p.add_argument("--source", choices=("net", "local"), default="local")
    p.add_argument("--hours", type=int, default=None)
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--timeout", type=int, default=900)
    p.add_argument("--label", default="ab")
    a = p.parse_args()
    ns = argparse.Namespace(source=a.source)
    session = dict(label=a.label, machine=machine_info(), started=time.strftime("%Y-%m-%d %H:%M:%S"), source=a.source,
                   bandwidth_start=run_zarr.bandwidth() if a.source == "net" else None)
    print("bandwidth", session["bandwidth_start"], flush=True)
    results = []
    for scenario in a.scenarios:
        hours = a.hours or SCENARIOS[scenario]["default_hours"]
        runs: dict[str, list[dict]] = {"main": [], "branch": []}
        for rep in range(a.runs):
            for side, py in (("main", a.a), ("branch", a.b)):
                os.environ["ZARR_PYTHON"] = py
                rec = run_zarr.run_once(ns, "gribtoarrow", scenario, hours, a.timeout)
                rec["rep"] = rep
                runs[side].append(rec)
                net = (rec.get("info") or {}).get("net") or {}
                print(f"{scenario:12s} {a.source} {hours:4d}h {side:7s} rep {rep}: wall {rec['wall_s']:7.2f}s "
                      f"rss {rec['peak_rss_bytes'] / 1e6:6.0f}MB bytes {net.get('bytes', 0) / 1e6:7.1f}MB "
                      f"req {net.get('requests', 0)} exit {rec['exit_code']}", flush=True)
                if rec["exit_code"]:
                    print(rec.get("error", "")[-600:], flush=True)
        for side in ("main", "branch"):
            ok = [r for r in runs[side] if r["exit_code"] == 0]
            net = [(r.get("info") or {}).get("net") or {} for r in ok]
            results.append(dict(
                scenario=scenario, source=a.source, hours=hours, side=side, runs=runs[side],
                wall_median_s=statistics.median(r["wall_s"] for r in ok) if ok else None,
                rss_median_bytes=statistics.median(r["peak_rss_bytes"] for r in ok) if ok else None,
                bytes_median=statistics.median(n.get("bytes", 0) for n in net) if ok else None,
                requests_median=statistics.median(n.get("requests", 0) for n in net) if ok else None))
        m = {r["side"]: r for r in results if r["scenario"] == scenario}
        print(f"== {scenario}: main {m['main']['wall_median_s']:.2f}s vs branch {m['branch']['wall_median_s']:.2f}s", flush=True)
    session["finished"] = time.strftime("%Y-%m-%d %H:%M:%S")
    session["bandwidth_end"] = run_zarr.bandwidth() if a.source == "net" else None
    RESULTS.mkdir(exist_ok=True)
    path = RESULTS / f"zarr_{a.label}.json"
    path.write_text(json.dumps(dict(session=session, results=results), indent=1, default=str))
    print("wrote", path, flush=True)


if __name__ == "__main__":
    main()
