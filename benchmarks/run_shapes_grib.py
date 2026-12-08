#!/usr/bin/env python3
"""Shapes benchmark on the GFS 0.25 deg GRIB file: gribtoarrow ``with_shapes`` vs xarray + cfgrib + regionmask.

    ECCODES_DIR=<prefix> python benchmarks/run_shapes_grib.py --scenarios g_countries g_small --runs 3 --label x

Scenarios (the same two shape sets as the Zarr ``e_countries`` / ``e_small``): the 2 m temperature of the GFS file
(6 forecast steps), cells="centre", long rows (shape_id, shape, datetime, latitude, longitude, value) -> one Parquet file.
``GRIB_BENCH_FILE`` overrides the path of gfs_subset.grib2 (default ``benchmarks/data/gfs_subset.grib2``).

Each repetition is a fresh process; the parent records wall time, CPU time and the peak RSS from ``wait4()`` rusage (as
``run.py`` / ``run_zarr.py``), repetitions are interleaved between the tools.
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

SCENARIOS = {"g_countries": "countries", "g_small": "small", "g_countries_frac": "countries", "g_small_frac": "small"}
TOOLS = ("gribtoarrow", "xarray")
FILTER = dict(shortName="2t", typeOfLevel="heightAboveGround", level=2)
OUT = HERE / "data" / "out"


def grib_file() -> Path:
    from common import DATASETS
    return Path(os.environ.get("GRIB_BENCH_FILE", DATASETS["gfs"]["path"]))


def out_path(scenario: str, tool: str) -> Path:
    d = Path(os.environ.get("SHAPES_OUT_DIR", OUT))
    return d / f"{scenario}_{tool}.parquet"


def worker(a) -> dict:
    from common import Timers, setup_eccodes_env
    from shapes_common import COLUMNS, LABEL, ensure_shapes, regionmask_long, write_long
    setup_eccodes_env()
    t = Timers()
    kind = SCENARIOS[a.scenario]
    frac = a.scenario.endswith("_frac")  # cells="fraction" vs regionmask mask_3D_frac_approx
    path = ensure_shapes()[kind]
    out = out_path(a.scenario, a.tool)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.unlink(missing_ok=True)
    w0, c0 = time.perf_counter(), time.process_time()
    info: dict = {}
    if a.tool == "gribtoarrow":
        from gribtoarrow import GribReader
        with t.phase("read"):
            reader = (GribReader(str(grib_file())).where(variable="2t", level_type="heightAboveGround", level=2)
                      .with_shapes(str(path), label=LABEL, if_empty="skip",
                                    cells="fraction" if frac else "centre"))
            table = reader.to_table()
        with t.phase("write"):
            write_long(out, table.select(["shape_id", "shape", "fraction"] + COLUMNS[2:] if frac else COLUMNS))
        info = dict(rows=table.num_rows)
    else:
        import xarray as xr
        import numpy as np
        with t.phase("open"):
            ds = xr.open_dataset(str(grib_file()), engine="cfgrib", backend_kwargs=dict(
                filter_by_keys=dict(FILTER), indexpath="", values_dtype=np.dtype("float64")))
            (name,) = ds.data_vars
            da = ds[name].swap_dims({"step": "valid_time"})
        table, info = regionmask_long(da, path, kind == "small", t, "latitude", "longitude", "valid_time", frac=frac)
        with t.phase("write"):
            write_long(out, table)
        info["rows"] = table.num_rows
    return dict(work_wall_s=time.perf_counter() - w0, work_cpu_s=time.process_time() - c0, phases_wall_s=t.wall,
                info=info)


def run_once(a, tool: str, scenario: str) -> dict:
    (HERE / "data").mkdir(exist_ok=True)
    result = HERE / "data" / f"result_{os.getpid()}.json"
    cmd = [sys.executable, str(Path(__file__).resolve()), "--worker", "--tool", tool, "--scenario", scenario,
           "--result", str(result)]
    t0 = time.perf_counter()
    p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    err = p.stderr.read()
    _, status, ru = os.wait4(p.pid, 0)
    wall = time.perf_counter() - t0
    code = os.waitstatus_to_exitcode(status)
    rss = ru.ru_maxrss if sys.platform == "darwin" else ru.ru_maxrss * 1024
    rec = dict(wall_s=wall, cpu_s=ru.ru_utime + ru.ru_stime, peak_rss_bytes=rss, exit_code=code)
    if code:
        rec["error"] = err[-3000:]
        return rec
    rec.update(json.loads(result.read_text()))
    result.unlink()
    rec["parquet_bytes"] = out_path(scenario, tool).stat().st_size
    return rec


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--worker", action="store_true")
    p.add_argument("--tool", choices=TOOLS)
    p.add_argument("--tools", nargs="*", default=list(TOOLS))
    p.add_argument("--scenario", choices=list(SCENARIOS))
    p.add_argument("--scenarios", nargs="*", default=["g_countries", "g_small"])
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--label", default="run")
    p.add_argument("--result")
    a = p.parse_args()
    if a.worker:
        Path(a.result).write_text(json.dumps(worker(a), default=str))
        return
    from shapes_common import shapes_info
    sys.path.insert(0, str(HERE / "zarr"))
    from zbench_common import machine_info
    session = dict(label=a.label, machine=machine_info(), started=time.strftime("%Y-%m-%d %H:%M:%S"),
                   grib=str(grib_file()), shapes=shapes_info())
    results = []
    for scenario in a.scenarios:
        reps: dict[str, list[dict]] = {tool: [] for tool in a.tools}
        for rep in range(a.runs):
            for tool in a.tools:
                rec = run_once(a, tool, scenario)
                rec["rep"] = rep
                reps[tool].append(rec)
                print(f"{scenario:12s} {tool:12s} rep {rep}: wall {rec['wall_s']:6.2f}s rss {rec['peak_rss_bytes'] / 1e6:6.0f}MB "
                      f"rows {(rec.get('info') or {}).get('rows')} exit {rec['exit_code']}", flush=True)
                if rec["exit_code"]:
                    print(rec.get("error", "")[-800:], flush=True)
        for tool in a.tools:
            ok = [r for r in reps[tool] if r["exit_code"] == 0]
            results.append(dict(scenario=scenario, tool=tool, runs=reps[tool],
                                wall_median_s=statistics.median(r["wall_s"] for r in ok) if ok else None,
                                rss_median_bytes=statistics.median(r["peak_rss_bytes"] for r in ok) if ok else None))
    session["finished"] = time.strftime("%Y-%m-%d %H:%M:%S")
    path = HERE / "results" / f"shapes_grib_{a.label}.json"
    path.write_text(json.dumps(dict(session=session, results=results), indent=1, default=str))
    print("wrote", path, flush=True)


if __name__ == "__main__":
    main()
