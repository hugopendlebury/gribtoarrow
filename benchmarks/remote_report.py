#!/usr/bin/env python3
"""Markdown tables from a results/remote-*.json written by remote_bench.py.

    python benchmarks/remote_report.py benchmarks/results/remote-<timestamp>.json [only_this_rep]
"""
from __future__ import annotations

import json
import statistics
import sys
from collections import defaultdict

LABEL = {"gta": "gribtoarrow `from_url`", "gta_w1": "gribtoarrow (1 decode thread)", "herbie": "Herbie + xarray",
         "herbie_fast": "FastHerbie + xarray", "herbie_gta": "Herbie download + gribtoarrow"}
ORDER = list(LABEL)


def med(xs):
    return statistics.median(xs)


def rng(xs, f="{:.2f}"):
    return f"{f.format(med(xs))} ({f.format(min(xs))}-{f.format(max(xs))})"


def main(path, only_rep=None):
    d = json.load(open(path))
    if only_rep is not None:        # e.g. a run that was cut short: keep one complete repetition
        d["runs"] = [r for r in d["runs"] if r.get("rep") == only_rep]
    m = d["machine"]
    print(f"cycle {d['date']} {d['cycle']:02d}z; started {m['start']}, finished {d.get('end')}; gribtoarrow {m['gribtoarrow_commit'][:9]}")
    print("versions:", ", ".join(f"{k} {v}" for k, v in m["versions"].items()))
    print("\nbandwidth / latency (32 MB ranged GET; median of 5 HEADs of the .idx):\n")
    print("| time | MB/s | Mbit/s | TTFB of the ranged GET (s) | HEAD .idx (s) |\n|---|---|---|---|---|")
    for b in d["bandwidth"]:
        print(f"| {b['at']} | {b['MB_s']:.2f} | {b['mbit_s']:.0f} | {b['ttfb_range_get_s']:.2f} | {b['head_idx_median_s']:.2f} |")
    runs = defaultdict(list)
    for r in d["runs"]:
        if "error" in r:
            print("ERROR", r["tool"], r["scenario"], r["variant"], r["error"][-200:])
            continue
        runs[(r["scenario"], r["variant"], r["tool"])].append(r)
    for variant in ("long", "points"):
        print(f"\n### variant `{variant}`: wall s median (min-max) / MB downloaded / HTTP requests / peak RSS MB\n")
        print("| scenario | tool | wall s | MB downloaded | requests | peak RSS MB | runs |\n|---|---|---|---|---|---|---|")
        for sc, sd in d["scenarios"].items():
            for t in ORDER:
                rs = runs.get((sc, variant, t))
                if not rs:
                    continue
                print(f"| {sc} | {LABEL[t]} | {rng([r['wall_s'] for r in rs])} | "
                      f"{med([r['http']['body_bytes'] for r in rs]) / 1e6:.2f} | {med([r['http']['requests'] for r in rs]):.0f} | "
                      f"{med([r['peak_rss_mb'] for r in rs]):.0f} | {len(rs)} |")
    print("\n### phase breakdown (median seconds inside the worker; `wall` is the whole process incl. interpreter start and imports)\n")
    for variant in ("long", "points"):
        print(f"\nvariant `{variant}`\n")
        print("| scenario | tool | wall | worker | phases (s) |\n|---|---|---|---|---|")
        for sc in d["scenarios"]:
            for t in ORDER:
                rs = runs.get((sc, variant, t))
                if not rs:
                    continue
                keys = sorted({k for r in rs for k in r["phases_s"]})
                ph = ", ".join(f"{k} {med([r['phases_s'].get(k, 0.0) for r in rs]):.2f}" for k in keys)
                print(f"| {sc} | {LABEL[t]} | {med([r['wall_s'] for r in rs]):.2f} | {med([r['work_wall_s'] for r in rs]):.2f} | {ph} |")
    print("\n### HTTP requests by kind (median per run, scenario S3 and S5, variant long)\n")
    for sc in ("S1", "S3", "S5"):
        for t in ORDER:
            rs = runs.get((sc, "long", t))
            if rs:
                print(f"- {sc} {LABEL[t]}:", {k: (v["n"], v["bytes"]) for k, v in rs[0]["http"]["by_kind"].items()})
    print("\nrun times of day:", min(r["started_at"] for rs in runs.values() for r in rs), "-",
          max(r["started_at"] for rs in runs.values() for r in rs))


if __name__ == "__main__":
    main(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else None)
