#!/usr/bin/env python3
"""Run Zarr benchmark configurations, each repetition in a fresh process, and write one JSON.

    python benchmarks/zarr/run_zarr.py --scenarios a_field c_clustered --tools gribtoarrow xarray tensorstore \
        --source net --runs 3 [--hours 168] --label session1

Run it as a script (not ``-m``).  Repetitions are interleaved (rep 1 of every tool, then rep 2, ...) so that drift of the
network speed hits all tools alike.  Per run the parent records wall time, CPU time and the peak RSS of the *whole
child process* from ``wait4()`` rusage (like ``run.py``); the worker records phase times and the bytes / requests its tool
made (gribtoarrow: ``store.stats``; xarray and zarrs: a counter around fsspec's ``_cat_file``; TensorStore: its own http
metrics).  For (b) the Parquet output is digested once (untimed) and deleted after every run.
"""
from __future__ import annotations

import argparse
import importlib
import json
import os
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from zbench_common import (ARCO_URL, MODULES, OUT, RESULTS, SCENARIOS, TOOLS, machine_info, out_path,  # noqa: E402
                           parquet_digest)


def worker(a) -> dict:
    from common import Timers
    t = Timers()
    mod = importlib.import_module(MODULES[a.tool])
    out = out_path(a.scenario, a.source, a.tool, a.hours)
    OUT.mkdir(parents=True, exist_ok=True)
    if out.is_dir():
        import shutil
        shutil.rmtree(out)
    else:
        out.unlink(missing_ok=True)
    w0, c0 = time.perf_counter(), time.process_time()
    info = mod.run(a.tool, a.scenario, a.source, a.hours, out, t)
    return dict(work_wall_s=time.perf_counter() - w0, work_cpu_s=time.process_time() - c0, phases_wall_s=t.wall,
                info=info)


def rss_bytes(ru) -> int:
    return ru.ru_maxrss if sys.platform == "darwin" else ru.ru_maxrss * 1024


def run_once(a, tool, scenario, hours, timeout) -> dict:
    result_path = OUT / f"result_{os.getpid()}_{tool}_{scenario}.json"
    OUT.mkdir(parents=True, exist_ok=True)
    # ZARR_PYTHON: run the worker with another interpreter (ab.py compares two builds of gribtoarrow in one session)
    cmd = [os.environ.get("ZARR_PYTHON", sys.executable), str(HERE / "run_zarr.py"), "--worker", "--tool", tool, "--scenario", scenario,
           "--source", a.source, "--hours", str(hours), "--result", str(result_path)]
    t0 = time.perf_counter()
    p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    err: list[str] = []
    th = threading.Thread(target=lambda: err.append(p.stderr.read()), daemon=True)
    th.start()
    killed = False
    deadline = time.time() + timeout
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
    wall = time.perf_counter() - t0
    code = os.waitstatus_to_exitcode(status)
    rec = dict(wall_s=wall, cpu_s=ru.ru_utime + ru.ru_stime, peak_rss_bytes=rss_bytes(ru), exit_code=code,
               timed_out=killed)
    if code != 0 or killed:
        rec["error"] = (err[0] if err else "")[-3000:]
        return rec
    rec.update(json.loads(result_path.read_text()))
    result_path.unlink()
    return rec


def bandwidth(mb: int = 24) -> dict:
    """Download throughput of this link: a few ARCO 2 m temperature chunks (about 2.3 MB each) over 16 connections."""
    from gribtoarrow._stores import HttpStore
    store = HttpStore(ARCO_URL, max_workers=16)
    keys = [f"2m_temperature/{1_100_000 + i}.0.0" for i in range(max(1, mb // 2))]
    t0 = time.perf_counter()
    got = store.get_many([(k, None, None) for k in keys])
    dt = time.perf_counter() - t0
    n = sum(len(g) for g in got if g)
    return dict(mb=n / 1e6, seconds=dt, mb_per_s=n / 1e6 / dt, at=time.strftime("%Y-%m-%d %H:%M:%S"))


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--worker", action="store_true")
    p.add_argument("--tool", choices=TOOLS)
    p.add_argument("--tools", nargs="*", default=["gribtoarrow", "xarray", "xarray_dask", "tensorstore"])
    p.add_argument("--scenario", choices=list(SCENARIOS))
    p.add_argument("--scenarios", nargs="*", default=[])
    p.add_argument("--source", choices=("net", "local"), default="net")
    p.add_argument("--hours", type=int, default=None, help="override the default hours of the scenarios")
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--timeout", type=int, default=900)
    p.add_argument("--label", default="run")
    p.add_argument("--result")
    a = p.parse_args()
    if a.worker:
        Path(a.result).write_text(json.dumps(worker(a), default=str))
        return

    session = dict(label=a.label, machine=machine_info(), started=time.strftime("%Y-%m-%d %H:%M:%S"),
                   source=a.source, bandwidth_start=bandwidth() if a.source == "net" else None)
    print("bandwidth", session["bandwidth_start"], flush=True)
    results = []
    for scenario in a.scenarios:
        hours = a.hours or SCENARIOS[scenario]["default_hours"]
        reps: dict[str, list[dict]] = {tool: [] for tool in a.tools}
        for rep in range(a.runs):
            for tool in a.tools:
                rec = run_once(a, tool, scenario, hours, a.timeout)
                rec["rep"] = rep
                if rec["exit_code"] == 0 and SCENARIOS[scenario]["kind"] == "shapes":
                    out = out_path(scenario, a.source, tool, hours)  # kept (overwritten by the next run): verify_shapes.py
                    rec["parquet_bytes"] = out.stat().st_size
                elif rec["exit_code"] == 0 and SCENARIOS[scenario]["kind"] == "parquet":
                    out = out_path(scenario, a.source, tool, hours)
                    rec["parquet_bytes"] = (out.stat().st_size if out.is_file()
                                            else sum(f.stat().st_size for f in out.rglob("*") if f.is_file()))
                    if rep == 0:
                        rec["digest"] = parquet_digest(out)
                    import shutil
                    shutil.rmtree(out) if out.is_dir() else out.unlink()
                reps[tool].append(rec)
                net = (rec.get("info") or {}).get("net") or {}
                print(f"{scenario:12s} {a.source} {hours:4d}h {tool:20s} rep {rep}: wall {rec['wall_s']:7.2f}s "
                      f"rss {rec['peak_rss_bytes'] / 1e6:7.0f}MB bytes {net.get('bytes', 0) / 1e6:8.1f}MB "
                      f"req {net.get('requests', 0)} exit {rec['exit_code']}", flush=True)
                if rec["exit_code"]:
                    print(rec.get("error", "")[-600:], flush=True)
        for tool in a.tools:
            ok = [r for r in reps[tool] if r["exit_code"] == 0]
            results.append(dict(scenario=scenario, source=a.source, hours=hours, tool=tool, runs=reps[tool],
                                wall_median_s=statistics.median(r["wall_s"] for r in ok) if ok else None,
                                rss_median_bytes=statistics.median(r["peak_rss_bytes"] for r in ok) if ok else None))
    session["finished"] = time.strftime("%Y-%m-%d %H:%M:%S")
    session["bandwidth_end"] = bandwidth() if a.source == "net" else None
    print("bandwidth end", session["bandwidth_end"], flush=True)
    RESULTS.mkdir(exist_ok=True)
    path = RESULTS / f"zarr_{a.label}.json"
    path.write_text(json.dumps(dict(session=session, results=results), indent=1, default=str))
    print("wrote", path, flush=True)


if __name__ == "__main__":
    main()
