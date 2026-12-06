#!/usr/bin/env python3
"""Run ONE benchmark configuration (tool, scenario, dataset, N) in fresh subprocesses and print the JSON result.

    python benchmarks/run.py --dataset gfs --scenario points --n 1000 --tool gribtoarrow [--runs 3] [--warmup 1]

(Run it as a script, not `-m`: the repo root contains the source package `gribtoarrow/`, which would shadow the
installed build if the repo root were on sys.path.)

Each repetition is a brand new `python run.py --worker ...` process; the parent measures wall time, CPU time
(user+sys) and peak RSS of the child from wait4()'s rusage.  The worker additionally reports the time spent in
named phases (scan/open/build/extract/write) so that decoding and Parquet writing are timed separately.
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import statistics
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

TOOLS = ("gribtoarrow", "eccodes", "eccodes_reuse", "xarray")
SCENARIOS = ("metadata", "decode", "points", "filtered", "cache")
MODULES = {"gribtoarrow": "tool_gribtoarrow", "eccodes": "tool_eccodes", "eccodes_reuse": "tool_eccodes",
           "xarray": "tool_xarray"}


def tool_supports(tool: str, scenario: str) -> bool:
    if tool == "eccodes_reuse":
        return scenario in ("points", "cache")
    if scenario == "cache":
        return tool != "xarray"
    return True


# --------------------------------------------------------------------------------------------------------------
# worker
# --------------------------------------------------------------------------------------------------------------
def out_file(a):
    from common import OUT
    return OUT / f"{a.tool}_{a.dataset}_{a.scenario}{'_' + str(a.n) if a.scenario == 'points' else ''}.parquet"


def worker(a) -> dict:
    from common import OUT, Timers, make_locations, setup_eccodes_env, loaded_eccodes_libs
    setup_eccodes_env()
    import importlib
    mod = importlib.import_module(MODULES[a.tool])
    fn_name = {"metadata": "metadata", "decode": "decode", "filtered": "filtered", "points": "points",
               "cache": "points"}[a.scenario]
    if a.tool == "eccodes_reuse":
        fn_name = "points_reuse"
    fn = getattr(mod, fn_name)
    t = Timers()
    extra: dict = {}
    OUT.mkdir(parents=True, exist_ok=True)
    out = out_file(a)
    out.unlink(missing_ok=True)
    w0, c0 = time.perf_counter(), time.process_time()
    if a.scenario == "metadata":
        rows = fn(a.dataset, t)
        import pyarrow as pa
        import pyarrow.parquet as pq
        pq.write_table(pa.Table.from_pylist(rows), str(out), compression="zstd")
        res = dict(messages=len(rows))
        if a.tool == "xarray":
            extra["cfgrib_log"] = sorted(set(mod.CFGRIB_LOG))
    elif a.scenario in ("decode", "filtered"):
        res = fn(a.dataset, out, t)
        res["parquet_bytes"] = out.stat().st_size
        if a.tool == "xarray":
            extra["cfgrib_log"] = sorted(set(mod.CFGRIB_LOG))
    else:
        lat, lon = make_locations(a.dataset, a.n)
        per = [] if a.scenario == "cache" else None
        res = fn(a.dataset, lat, lon, None if a.scenario == "cache" else out, t, per_message=per,
                 max_messages=a.max_messages) if a.tool != "xarray" else fn(a.dataset, lat, lon, out, t)
        res["max_messages"] = a.max_messages
        if per is not None:
            extra["per_message_s"] = per
        elif out.exists():
            res["parquet_bytes"] = out.stat().st_size
        if a.tool == "xarray":
            extra["cfgrib_log"] = sorted(set(mod.CFGRIB_LOG))
    total_w, total_c = time.perf_counter() - w0, time.process_time() - c0
    from importlib.metadata import version
    env = {"libeccodes_loaded": loaded_eccodes_libs()}
    try:
        import eccodes
        env["eccodes_python_api_version"] = eccodes.codes_get_api_version() if a.tool != "gribtoarrow" else None
    except Exception:
        pass
    env["versions"] = {p: version(p) for p in ("gribtoarrow", "eccodes", "cfgrib", "xarray", "pandas", "pyarrow",
                                               "numpy", "scipy")}
    return dict(work_wall_s=total_w, work_cpu_s=total_c, phases_wall_s=t.wall, phases_cpu_s=t.cpu,
                result=res, extra=extra, env=env)


# --------------------------------------------------------------------------------------------------------------
# parent
# --------------------------------------------------------------------------------------------------------------
def rss_bytes(ru) -> int:
    return ru.ru_maxrss if sys.platform == "darwin" else ru.ru_maxrss * 1024


def run_once(a, timeout) -> dict:
    result_path = HERE / "results" / "tmp" / f"{os.getpid()}_{a.tool}_{a.scenario}_{a.dataset}_{a.n}.json"
    result_path.parent.mkdir(parents=True, exist_ok=True)
    cmd = [sys.executable, str(HERE / "run.py"), "--worker", "--tool", a.tool, "--scenario", a.scenario,
           "--dataset", a.dataset, "--n", str(a.n), "--max-messages", str(a.max_messages),
           "--result", str(result_path)]
    t0 = time.perf_counter()
    p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, env=os.environ.copy())
    killed = False
    try:
        # communicate() would reap the child before we can call wait4, so poll stderr via a reader thread-free trick:
        import threading
        err = []
        th = threading.Thread(target=lambda: err.append(p.stderr.read()), daemon=True)
        th.start()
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
    finally:
        pass
    wall = time.perf_counter() - t0
    code = os.waitstatus_to_exitcode(status)
    rec = dict(wall_s=wall, cpu_s=ru.ru_utime + ru.ru_stime, peak_rss_bytes=rss_bytes(ru), exit_code=code,
               timed_out=killed)
    if code != 0 or killed:
        rec["error"] = (err[0] if err else "")[-2000:]
        return rec
    rec.update(json.loads(result_path.read_text()))
    result_path.unlink()
    return rec


def summarise(runs: list[dict], key) -> dict:
    v = [key(r) for r in runs]
    return dict(median=statistics.median(v), min=min(v), max=max(v), n=len(v))


def run_config(a, timeout=900) -> dict:
    cfg = dict(tool=a.tool, scenario=a.scenario, dataset=a.dataset, n=a.n if a.scenario in ("points", "cache") else None,
               max_messages=a.max_messages or None)
    recs, warm = [], None
    for i in range(a.warmup + a.runs):
        r = run_once(a, timeout)
        if r.get("exit_code") != 0 or r.get("timed_out"):
            out_file(a).unlink(missing_ok=True)   # never leave a truncated Parquet behind
            return dict(cfg, status="failed", error=r.get("error"), timed_out=r.get("timed_out"), wall_s=r["wall_s"])
        if i < a.warmup:
            warm = r
            # a very slow configuration: do not repeat it, the warm-up is the single measurement
            if r["wall_s"] > a.slow_limit:
                recs = [r]
                cfg["single_run"] = True
                break
            continue
        recs.append(r)
    phase_names = sorted({k for r in recs for k in r["phases_wall_s"]})
    out = dict(cfg, status="ok", runs=len(recs), wall_s=summarise(recs, lambda r: r["wall_s"]),
               cpu_s=summarise(recs, lambda r: r["cpu_s"]),
               peak_rss_mb=summarise(recs, lambda r: r["peak_rss_bytes"] / 2**20),
               work_wall_s=summarise(recs, lambda r: r["work_wall_s"]),
               phases_wall_s={p: summarise(recs, lambda r, p=p: r["phases_wall_s"].get(p, 0.0)) for p in phase_names},
               result=recs[-1]["result"], extra=recs[-1]["extra"], env=recs[-1]["env"])
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", choices=("gfs", "hrrr", "multi", "mixed"), required=True)
    ap.add_argument("--scenario", choices=SCENARIOS, required=True)
    ap.add_argument("--tool", choices=TOOLS, required=True)
    ap.add_argument("--n", type=int, default=1000)
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--warmup", type=int, default=1)
    ap.add_argument("--slow-limit", type=float, default=120.0, help="seconds; slower warm-ups are not repeated")
    ap.add_argument("--timeout", type=float, default=900.0)
    ap.add_argument("--max-messages", type=int, default=0,
                    help="points/cache only: stop after this many messages (for tools too slow to finish)")
    ap.add_argument("--worker", action="store_true")
    ap.add_argument("--result")
    a = ap.parse_args()
    if a.worker:
        Path(a.result).write_text(json.dumps(worker(a)))
        return
    if not tool_supports(a.tool, a.scenario):
        sys.exit(f"{a.tool} does not implement {a.scenario}")
    print(json.dumps(run_config(a, a.timeout), indent=1))


if __name__ == "__main__":
    main()
