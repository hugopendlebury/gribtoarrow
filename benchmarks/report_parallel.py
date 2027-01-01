#!/usr/bin/env python3
"""Markdown tables (results/parallel/tables.md) and the speedup chart (results/parallel_speedup.png) for the parallel
benchmark.   python benchmarks/report_parallel.py
PARALLEL_RESULTS=<directory in results/> selects another session (tables only, the chart needs every worker count)."""
from __future__ import annotations

import json
import os
from pathlib import Path

HERE = Path(__file__).resolve().parent
SESSION = os.environ.get("PARALLEL_RESULTS", "parallel")
RES = HERE / "results" / SESSION
LABEL = {
    "seq_gta": "gribtoarrow, sequential loop",
    "gta_map": "gribtoarrow `map` -> 1 file",
    "gta_parts": "gribtoarrow `map`, worker threads write part files",
    "gta_export": "gribtoarrow `to_parquet`, a file per worker",
    "gta_export_single": "gribtoarrow `to_parquet(single_file=True)`",
    "seq_ecc": "eccodes-python, sequential",
    "ecc_proc": "eccodes-python, process pool -> parts -> merged 1 file",
    "ecc_proc_parts": "eccodes-python, process pool, parts only (merge time subtracted)",
    "ecc_thr": "eccodes-python, threads -> 1 file",
    "seq_xr": "xarray + cfgrib, sequential",
    "xr_thr": "xarray + cfgrib + dask threads (part files)",
    "xr_dist": "xarray + cfgrib + dask distributed, processes (part files)",
}
ORDER = ["seq_gta", "gta_map", "gta_parts", "gta_export", "gta_export_single",
         "seq_ecc", "ecc_proc", "ecc_proc_parts", "ecc_thr", "seq_xr", "xr_thr", "xr_dist"]
COLOR = {"gta_map": "#1f77b4", "gta_parts": "#6baed6", "ecc_proc": "#d62728", "ecc_proc_parts": "#ff9896",
         "ecc_thr": "#9467bd", "xr_thr": "#2ca02c", "xr_dist": "#98df8a"}
DS = ["gfs", "hrrr", "multi", "mixed"]


def load(ds, sc):
    p = RES / f"{ds}_{sc}.json"
    return json.loads(p.read_text())["entries"] if p.exists() else []


def table(ds, sc):
    """{label key: {workers: dict(wall, rss, util, status, verify, single)}}"""
    t = {}
    for e in load(ds, sc):
        ve = e.get("variant_ecc", "kdtree")
        key = e["tool"] + ("" if ve == "kdtree" or not e["tool"].endswith(("ecc", "proc", "thr")) else "|reuse")
        if e["status"] != "ok":
            t.setdefault(key, {})[e["workers"]] = dict(status=e["status"], error=(e.get("error") or "")[-200:])
            continue
        d = dict(status="ok", wall=e["wall_s"]["median"], lo=e["wall_s"]["min"], hi=e["wall_s"]["max"],
                 rss=e["peak_rss_sum_mb"]["median"], util=e["cpu_util"]["median"], single=e.get("single_run"),
                 verify=e.get("verify"), phases=e["phases_wall_s"], result=e["result"])
        t.setdefault(key, {})[e["workers"]] = d
        if e["tool"] == "ecc_proc":
            m = e["phases_wall_s"].get("merge", {"median": 0})["median"]
            t.setdefault(key.replace("ecc_proc", "ecc_proc_parts"), {})[e["workers"]] = dict(
                d, wall=d["wall"] - m, lo=d["lo"] - m, hi=d["hi"] - m, verify=None)
    return t


def fmt_key(k):
    base, _, v = k.partition("|")
    return LABEL.get(base, base) + (" (eccodes nearest search, index reuse)" if v else "")


def md(ds, sc):
    t = table(ds, sc)
    if not t:
        return ""
    gta_best = min((d["wall"] for k in ("gta_map", "gta_parts", "gta_export", "gta_export_single") for d in t.get(k, {}).values() if d.get("status") == "ok"),
                   default=None)
    rows = ["| strategy | seq | 1 worker | 2 | 4 | 8 | speedup at 8 vs own 1 worker | speed vs gribtoarrow best (1.0 = equal, below 1 = slower) |", "|---|---|---|---|---|---|---|---|"]
    for base in ORDER:
        for k in sorted(k for k in t if k.partition("|")[0] == base):
            cells, w = t[k], {}
            c = []
            for ws in (1, 2, 4, 8):
                d = cells.get(ws)
                if d is None:
                    c.append("")
                elif d.get("status") != "ok":
                    c.append(d["status"].replace("_", " "))
                else:
                    c.append(f"{d['wall']:.2f} s / {d['rss']:.0f} MB / {d['util']:.1f}x" + (" (single run)" if d.get("single") else ""))
                    w[ws] = d
            if base.startswith("seq_"):
                d = cells.get(1)
                seq = c[0] if d else ""
                rows.append(f"| {fmt_key(k)} | {seq} | | | | | | |")
                continue
            sp = f"{w[1]['wall'] / w[8]['wall']:.2f}x" if 1 in w and 8 in w else ""
            best = min((d["wall"] for d in w.values()), default=None)
            vs = f"{gta_best / best:.2f}x" if best and gta_best else ""
            rows.append(f"| {fmt_key(k)} | | {' | '.join(c)} | {sp} | {vs} |")
    return "\n".join(rows)


def chart():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, axes = plt.subplots(2, 4, figsize=(17, 8), sharex=True)
    for r, sc in enumerate(("decode", "points")):
        for c, ds in enumerate(DS):
            ax = axes[r][c]
            t = table(ds, sc)
            ax.plot([1, 8], [1, 8], color="#bbbbbb", lw=1, ls="--", label="ideal")
            for k in ORDER:
                for key in (k, k + "|reuse"):
                    cells = t.get(key, {})
                    pts = [(w, cells[1]["wall"] / cells[w]["wall"]) for w in (1, 2, 4, 8)
                           if w in cells and cells[w].get("status") == "ok" and 1 in cells and cells[1].get("status") == "ok"]
                    if len(pts) > 1 and k in COLOR:
                        ax.plot(*zip(*pts), marker="o", color=COLOR[k], lw=2, ls=":" if "reuse" in key else "-",
                                label=fmt_key(key))
            ax.set_title(f"{ds}: {'full decode -> Parquet' if sc == 'decode' else 'nearest points, N=100k'}", fontsize=10)
            ax.set_xscale("log", base=2)
            ax.set_xticks([1, 2, 4, 8], ["1", "2", "4", "8"])
            ax.set_ylim(0.5, 8.5)
            ax.grid(alpha=0.25)
            if c == 0:
                ax.set_ylabel("speedup vs own 1-worker run")
            if r == 1:
                ax.set_xlabel("workers")
    h, l = axes[0][0].get_legend_handles_labels()
    seen = {}
    for a in axes.ravel():
        for hh, ll in zip(*a.get_legend_handles_labels()):
            seen.setdefault(ll, hh)
    fig.legend(seen.values(), seen.keys(), loc="lower center", ncol=3, fontsize=8, frameon=False)
    fig.tight_layout(rect=(0, 0.1, 1, 1))
    out = HERE / "results" / "parallel_speedup.png"
    fig.savefig(out, dpi=130)
    print("wrote", out)


def main():
    parts = []
    for sc, title in (("decode", "A. Full decode to Parquet"), ("points", "B. Nearest points, N = 100,000, all messages to Parquet")):
        parts.append(f"### {title}\n")
        for ds in DS:
            m = md(ds, sc)
            if m:
                parts.append(f"**{ds}**\n\n{m}\n")
    (RES / "tables.md").write_text("\n".join(parts))
    print("wrote", RES / "tables.md")
    if SESSION == "parallel":
        chart()


if __name__ == "__main__":
    main()
