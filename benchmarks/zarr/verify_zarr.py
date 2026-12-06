#!/usr/bin/env python3
"""Check that every tool returned bit-identical values in every Zarr benchmark scenario.

    python benchmarks/zarr/verify_zarr.py [--results benchmarks/results/zarr_*.json ...]

* (a), (c), (d): the ``.npz`` outputs left in the scratch dir by the last repetition of every tool: float32 values
  compared as uint32 bit patterns (NaN == NaN), plus the grid coordinates of the cell each point read.
* (b): the per (variable, hour) digests (rows, crc32 of the float32 latitudes, longitudes and values) that ``run_zarr.py``
  stored in the results JSON from the first repetition's Parquet file (the files themselves are deleted).
The reference is xarray + zarr-python 3 (``xarray``); every other tool is compared to it.  Writes
``benchmarks/results/zarr_verify.json`` and exits 1 on any mismatch.
"""
from __future__ import annotations

import argparse
import glob
import json
import sys
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from zbench_common import OUT, RESULTS, SCENARIOS  # noqa: E402

REFERENCE = "xarray"


def bits(a: np.ndarray) -> np.ndarray:
    a = np.asarray(a, dtype=np.float32).copy()
    a[np.isnan(a)] = np.float32("nan")
    return a.view(np.uint32)


def compare_npz(ref: Path, other: Path) -> dict:
    r, o = np.load(ref), np.load(other)
    rv, ov = r["values"], o["values"]
    out = dict(shape=list(rv.shape), values=int(rv.size), nans=int(np.isnan(rv).sum()))
    if rv.shape != ov.shape:
        return dict(out, identical=False, error=f"shape {ov.shape} != {rv.shape}")
    mismatches = int((bits(rv) != bits(ov)).sum())
    out["mismatches"] = mismatches
    fin = np.isfinite(rv) & np.isfinite(ov)
    out["max_abs_diff"] = float(np.abs(rv[fin].astype(np.float64) - ov[fin].astype(np.float64)).max()) if fin.any() else 0.0
    if "nlat" in r.files:
        out["nearest_cells_identical"] = bool(np.array_equal(r["nlat"], o["nlat"]) and np.array_equal(r["nlon"], o["nlon"]))
    out["identical"] = mismatches == 0 and out.get("nearest_cells_identical", True)
    return out


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--results", nargs="*", default=sorted(glob.glob(str(RESULTS / "zarr_*.json"))))
    a = p.parse_args()
    report: list[dict] = []
    digests: dict[tuple, dict[str, dict]] = {}
    for f in a.results:
        if f.endswith("zarr_verify.json") or "smoke" in f:
            continue
        data = json.loads(Path(f).read_text())
        for r in data["results"]:
            if SCENARIOS[r["scenario"]]["kind"] == "parquet":
                for run in r["runs"]:
                    if run.get("digest"):
                        digests.setdefault((r["scenario"], r["source"], r["hours"]), {})[r["tool"]] = run["digest"]
    seen = set()
    for f in a.results:
        if f.endswith("zarr_verify.json") or "smoke" in f:
            continue
        for r in json.loads(Path(f).read_text())["results"]:
            seen.add((r["scenario"], r["source"], r["hours"]))
    ok = True
    for scenario, source, hours in sorted(seen):
        kind = SCENARIOS[scenario]["kind"]
        entry = dict(scenario=scenario, source=source, hours=hours, kind=kind, tools={})
        if kind == "parquet":
            got = digests.get((scenario, source, hours), {})
            ref = got.get(REFERENCE)
            for tool, d in got.items():
                if ref is None:
                    break
                same = d["rows"] == ref["rows"] and d["fields"] == ref["fields"]
                entry["tools"][tool] = dict(identical=same, rows=d["rows"], fields=len(d["fields"]))
        else:
            ref = OUT / f"{scenario}_{source}_{hours}h_{REFERENCE}.npz"
            for path in sorted(OUT.glob(f"{scenario}_{source}_{hours}h_*.npz")):
                tool = path.stem.split(f"{hours}h_", 1)[1]
                if tool == REFERENCE:
                    continue
                entry["tools"][tool] = compare_npz(ref, path)
        for tool, res in entry["tools"].items():
            flag = "identical" if res["identical"] else "DIFFERENT"
            ok &= bool(res["identical"])
            print(f"{scenario:12s} {source:5s} {hours:4d}h {tool:22s} vs {REFERENCE}: {flag} {res}")
        report.append(entry)
    (RESULTS / "zarr_verify.json").write_text(json.dumps(report, indent=1))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
