#!/usr/bin/env python3
"""Markdown tables for the Zarr benchmark from ``benchmarks/results/zarr_*.json`` (written by ``run_zarr.py``).

    python benchmarks/zarr/report_zarr.py > benchmarks/results/zarr_tables.md

One table per (scenario, source, hours): wall time (median of the runs, all runs listed), peak RSS of the whole process,
MB downloaded and HTTP requests, and the speed up of gribtoarrow over each tool (ratio of median wall times).  When
several JSON files contain the same configuration the one with the latest label (sorted by name) wins.
"""
from __future__ import annotations

import glob
import json
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from zbench_common import RESULTS, SCENARIOS  # noqa: E402

TITLES = {
    "a_field": "(a) one global field, 2m_temperature, 1 hour -> in memory",
    "b_parquet": "(b) 3 single-level variables x {hours} hours -> Parquet (long format)",
    "c_scattered": "(c) 2m_temperature, 1,000 scattered global points x {hours} hours",
    "c_clustered": "(c) 2m_temperature, 1,000 clustered points (5x5 degree box over the UK) x {hours} hours",
    "d_clustered": "(d) temperature, 10 clustered points x 37 levels x {hours} hours",
    "d_scattered": "(d) temperature, 10 scattered points x 37 levels x {hours} hours",
}
LABELS = {"gribtoarrow": "gribtoarrow (iterate fields)", "gribtoarrow_lowmem": "gribtoarrow, 32 MiB chunk cache", "gribtoarrow_map": "gribtoarrow `map` (8 threads) + 1 writer", "gribtoarrow_parquet": "gribtoarrow `to_parquet` (4 workers)",
          "xarray": "xarray + zarr-python 3", "xarray_dask": "xarray + zarr-python 3 + Dask threads",
          "xarray_zarrs": "xarray + zarrs-python", "tensorstore": "TensorStore"}


def load() -> dict[tuple, dict[str, dict]]:
    configs: dict[tuple, dict[str, dict]] = {}
    for f in sorted(glob.glob(str(RESULTS / "zarr_*.json"))):
        if "verify" in f or "smoke" in f:
            continue
        data = json.loads(Path(f).read_text())
        for r in data["results"]:
            r["_label"] = data["session"]["label"]
            r["_bandwidth"] = (data["session"].get("bandwidth_start") or {}).get("mb_per_s")
            configs.setdefault((r["scenario"], r["source"], r["hours"]), {})[r["tool"]] = r
    return configs


def mb(x) -> str:
    return f"{x / 1e6:,.1f}" if x is not None else "n/a"


def row(tool: str, r: dict, gta: dict | None) -> str:
    ok = [x for x in r["runs"] if x["exit_code"] == 0]
    if not ok:
        return f"| {LABELS[tool]} | failed | | | | | |"
    walls = [x["wall_s"] for x in r["runs"] if x["exit_code"] == 0]
    med = statistics.median(walls)
    runs = ", ".join(f"{w:.2f}" for w in walls)
    rss = statistics.median(x["peak_rss_bytes"] for x in ok) / 1e6
    nets = [(x.get("info") or {}).get("net") for x in ok]
    net = nets[0] if nets and nets[0] else None
    if tool == "xarray_zarrs":
        net = None  # zarrs-python reads some chunks with its own HTTP client, which the fsspec counter cannot see
    nbytes = net["bytes"] if net else None
    reqs = net["requests"] if net else None
    ratio = ""
    if gta and gta.get("wall_median_s") and tool != "gribtoarrow":
        ratio = f"{med / gta['wall_median_s']:.2f}x"
    elif tool == "gribtoarrow":
        ratio = "1 (ref.)"
    work = statistics.median(x["work_wall_s"] for x in ok)
    return (f"| {LABELS[tool]} | **{med:.2f}** ({runs}) | {work:.2f} | {rss:,.0f} | {mb(nbytes)} | "
            f"{reqs if reqs is not None else 'n/a'} | {ratio} | {r['_label']} |")


def main() -> None:
    configs = load()
    order = list(SCENARIOS)
    for key in sorted(configs, key=lambda k: (k[1] != "net", order.index(k[0]), k[2])):
        scenario, source, hours = key
        tools = configs[key]
        title = TITLES[scenario].format(hours=hours)
        print(f"#### {title} [{'network' if source == 'net' else 'local copy'}]\n")
        bw = {t["_bandwidth"] for t in tools.values() if t.get("_bandwidth")}
        if bw:
            print(f"Link at the start of the session: {', '.join(f'{b:.1f}' for b in sorted(bw))} MB/s.\n")
        print("| tool | process wall s, median (runs) | in-process s (after imports) | peak RSS MB | MB downloaded | requests | wall time / gribtoarrow | session |")
        print("|---|---|---|---|---|---|---|---|")
        gta = tools.get("gribtoarrow")
        for tool in LABELS:
            if tool in tools:
                print(row(tool, tools[tool], gta))
        print()


if __name__ == "__main__":
    main()
