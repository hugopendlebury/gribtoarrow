#!/usr/bin/env python3
"""Markdown table for the xarray chunk experiments (results/parallel/xrc_tables.md)."""
from __future__ import annotations

import json
from pathlib import Path

RES = Path(__file__).resolve().parent / "results" / "parallel"
VAR = {"eager": "eager (no chunks)", "auto": "`chunks={}`", "permsg": "one message per chunk"}
SCHED = {("sync", 1): "synchronous", ("threads", 4): "threads 4", ("threads", 8): "threads 8", ("dist", 4): "distributed, 4 procs"}


def main():
    ent = json.loads((RES / "xrc.json").read_text())["entries"]
    info = {}
    for e in ent:
        if e["variant"] == "info" and e["status"] == "ok" and e["xr_variant"] != "literal":
            info[(e["dataset"], e["xr_variant"])] = e["result"]["graph_tasks"]
    last = {}
    for e in ent:            # the last run of a configuration wins (the first GFS entries are smoke tests)
        if e["variant"] in VAR:
            last[(e["scenario"], e["dataset"], e["variant"], e["sched"], e["workers"])] = e
    out = []
    for sc in ("decode", "points"):
        out.append(f"\n**{'Full decode -> Parquet' if sc == 'decode' else 'Nearest points, N = 100,000'}** "
                   "(single run each; open = cfgrib open + `chunk`, rest = decode/select + Parquet)\n")
        out.append("| dataset | variant | scheduler | wall s | open s | rest s | peak RSS MB | dask tasks | = eager output |")
        out.append("|---|---|---|---|---|---|---|---|---|")
        for ds in ("gfs", "hrrr", "multi", "mixed"):
            for v in VAR:
                for (kind, w), name in SCHED.items():
                    e = last.get((sc, ds, v, kind, w))
                    if not e:
                        continue
                    tasks = {"eager": 0}.get(v, info.get((ds, v)))
                    if e["status"] != "ok":
                        out.append(f"| {ds} | {VAR[v]} | {name} | failed after {e['wall_s_at_abort']:.0f} s | | | "
                                   f"{e['peak_rss_mb_at_abort']:.0f} (last sample) | {tasks if tasks is not None else 'n/a'} | no output |")
                        continue
                    ph = e["phases_wall_s"]
                    op = ph.get("open", ph.get("setup", {"median": 0}))["median"]
                    ver = e.get("verify", {}).get("vs_own_sequential")
                    eq = "reference" if v == "eager" else ("bit-identical" if ver and ver.get("identical") else "NOT identical")
                    out.append(f"| {ds} | {VAR[v]} | {name} | {e['wall_s']['median']:.1f} | {op:.1f} | "
                               f"{e['wall_s']['median'] - op:.1f} | {e['peak_rss_sum_mb']['median']:.0f} | "
                               f"{tasks if tasks is not None else 'n/a'} | {eq} |")
    (RES / "xrc_tables.md").write_text("\n".join(out) + "\n")
    print("\n".join(out))


if __name__ == "__main__":
    main()
