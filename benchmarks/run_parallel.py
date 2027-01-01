#!/usr/bin/env python3
"""Cross-tool parallel benchmark (1/2/4/8 workers): one configuration per call, each run in a fresh process tree.

    python benchmarks/run_parallel.py run --tool gta_map --scenario decode --dataset gfs --workers 4
    python benchmarks/run_parallel.py matrix --dataset gfs --scenario decode          # the whole plan for one cell
    python benchmarks/run_parallel.py xrc --dataset gfs --scenario decode --variant permsg --sched threads --workers 8

Tools: seq_gta gta_map gta_parts gta_export gta_export_single | seq_ecc ecc_thr ecc_proc | seq_xr xr_thr xr_dist | xrc (xarray chunk experiments)
Measured per run by the parent: wall time, user+sys CPU of the whole process tree (wait4 rusage of the worker, which
includes reaped descendants), and peak RSS = max over 50 ms samples of the RSS summed over the worker and ALL its
descendants (psutil).  The tree is killed when the summed RSS exceeds --rss-limit-gb (default 12).
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

POINTS_N = 100_000
# (another directory keeps the results of an earlier session, which `matrix` would otherwise continue)
RES = HERE / "results" / os.environ.get("PARALLEL_RESULTS", "parallel")


def out_path(a) -> Path:
    from common import OUT
    tag = f"p_{a.tool}_{a.dataset}_{a.scenario}"
    if a.scenario == "points":
        tag += f"_{a.n}"
    if a.tool == "xrc":
        tag += f"_{a.variant}_{a.sched}"
    tag += f"_w{a.workers}"
    if a.variant_ecc != "kdtree" and a.tool.startswith(("seq_ecc", "ecc")):
        tag += "_reuse"
    if a.tool in ("gta_parts", "gta_export", "xr_thr", "xr_dist"):
        return OUT / tag
    return OUT / (tag + ".parquet")


def ref_path(a, family) -> Path:
    from common import OUT
    tag = f"ref_{family}_{a.dataset}_{a.scenario}" + (f"_{a.n}" if a.scenario == "points" else "")
    if family == "ecc" and a.variant_ecc != "kdtree":
        tag += "_reuse"
    return OUT / (tag + ".parquet")


def family_of(tool):
    return {"seq_gta": "gta", "gta_map": "gta", "gta_parts": "gta", "gta_export": "gta", "gta_export_single": "gta", "seq_ecc": "ecc", "ecc_thr": "ecc",
            "ecc_proc": "ecc", "seq_xr": "xr", "xr_thr": "xr", "xr_dist": "xr", "xrc": "xr"}[tool]


# ------------------------------------------------------------------------------------------------------------
# worker
# ------------------------------------------------------------------------------------------------------------
def worker(a) -> dict:
    from common import OUT, Timers, loaded_eccodes_libs, make_locations, setup_eccodes_env
    setup_eccodes_env()
    OUT.mkdir(parents=True, exist_ok=True)
    out = out_path(a)
    if out.is_dir():
        shutil.rmtree(out)
    else:
        out.unlink(missing_ok=True)
    t = Timers()
    lat = lon = None
    if a.scenario == "points":
        lat, lon = make_locations(a.dataset, a.n)
    w0, c0 = time.perf_counter(), time.process_time()
    sc, ds, w, tool = a.scenario, a.dataset, a.workers, a.tool
    extra = {}
    if tool == "seq_gta":
        import tool_gribtoarrow as G
        res = G.decode(ds, out, t) if sc == "decode" else G.points(ds, lat, lon, out, t)
    elif tool in ("gta_map", "gta_parts"):
        import tool_parallel as P
        res = P.gta_run(sc, ds, out, t, w, tool == "gta_parts", lat, lon)
    elif tool in ("gta_export", "gta_export_single"):
        import tool_parallel as P
        res = P.gta_export(sc, ds, out, t, w, tool == "gta_export_single", lat, lon)
    elif tool == "seq_ecc":
        import tool_parallel as P
        res = P.ecc_seq(sc, ds, out, t, a.variant_ecc, lat, lon)
    elif tool == "ecc_thr":
        import tool_parallel as P
        res = P.ecc_threads(sc, ds, out, t, w, a.variant_ecc, lat, lon)
    elif tool == "ecc_proc":
        import tool_parallel as P
        res = P.ecc_proc(sc, ds, out, t, w, a.variant_ecc, a.n if sc == "points" else 0)
    elif tool == "seq_xr":
        import tool_xarray as X
        res = X.decode(ds, out, t) if sc == "decode" else X.points(ds, lat, lon, out, t)
        extra["cfgrib_log"] = sorted(set(X.CFGRIB_LOG))
    elif tool in ("xr_thr", "xr_dist"):
        import tool_parallel_xr as PX
        kind = "threads" if tool == "xr_thr" else "dist"
        if sc == "decode":
            res = PX.xr_decode_parts(ds, out, t, kind, w)
        else:
            res = PX.xr_points(ds, lat, lon, out, t, kind, w)
    elif tool == "xrc":
        import tool_parallel_xr as PX
        if a.variant == "info":
            res = PX.xrc_info(ds, a.xr_variant, t)
        elif a.variant == "dataframe":
            res = PX.xrc_dataframe(ds, t, "permsg", a.sched, w)
        elif sc == "decode":
            res = PX.xrc_decode(ds, out, t, a.variant, a.sched, w)
        else:
            res = PX.xr_points(ds, lat, lon, out, t, a.sched, w, a.variant)
    else:
        raise SystemExit(tool)
    wall, cpu = time.perf_counter() - w0, time.process_time() - c0
    from importlib.metadata import version
    env = dict(libeccodes_loaded=loaded_eccodes_libs(),
               versions={p: version(p) for p in ("gribtoarrow", "eccodes", "cfgrib", "xarray", "dask", "distributed",
                                                  "pyarrow", "numpy", "scipy")})
    return dict(work_wall_s=wall, work_cpu_s=cpu, phases_wall_s=t.wall, result=res, extra=extra, env=env)


# ------------------------------------------------------------------------------------------------------------
# parent: process tree sampling
# ------------------------------------------------------------------------------------------------------------
def tree_rss(proc):
    import psutil
    tot = 0
    try:
        for p in [proc] + proc.children(recursive=True):
            try:
                tot += p.memory_info().rss
            except psutil.Error:
                pass
    except psutil.Error:
        pass
    return tot


def kill_tree(proc):
    import psutil
    try:
        for c in proc.children(recursive=True):
            c.kill()
        proc.kill()
    except psutil.Error:
        pass


def run_once(a, timeout) -> dict:
    import psutil
    rp = RES / "tmp" / f"{os.getpid()}.json"
    rp.parent.mkdir(parents=True, exist_ok=True)
    cmd = [sys.executable, str(HERE / "run_parallel.py"), "worker", "--tool", a.tool, "--scenario", a.scenario,
           "--dataset", a.dataset, "--workers", str(a.workers), "--n", str(a.n), "--variant-ecc", a.variant_ecc,
           "--variant", a.variant, "--xr-variant", a.xr_variant, "--sched", a.sched, "--result", str(rp)]
    t0 = time.perf_counter()
    errf = open(RES / "tmp" / f"{os.getpid()}.err", "w")
    p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=errf, env=os.environ.copy())
    ps = psutil.Process(p.pid)
    peak, aborted, killed = 0, False, False
    limit = a.rss_limit_gb * 2**30
    while True:
        pid, status, ru = os.wait4(p.pid, os.WNOHANG)
        if pid:
            break
        r = tree_rss(ps)
        peak = max(peak, r)
        if r > limit:
            kill_tree(ps)
            aborted = True
        if time.perf_counter() - t0 > timeout:
            kill_tree(ps)
            killed = True
        time.sleep(0.05)
    wall = time.perf_counter() - t0
    errf.close()
    err = Path(errf.name).read_text()[-1500:]
    Path(errf.name).unlink()
    code = os.waitstatus_to_exitcode(status)
    rec = dict(wall_s=wall, cpu_s=ru.ru_utime + ru.ru_stime, peak_rss_sum_bytes=peak,
               main_maxrss_bytes=ru.ru_maxrss, exit_code=code, rss_aborted=aborted, timed_out=killed)
    if code != 0:
        rec["error"] = err
        return rec
    rec.update(json.loads(rp.read_text()))
    rp.unlink()
    return rec


def summ(v):
    return dict(median=statistics.median(v), min=min(v), max=max(v), n=len(v))


def run_config(a) -> dict:
    cfg = dict(tool=a.tool, scenario=a.scenario, dataset=a.dataset, workers=a.workers,
               n=a.n if a.scenario == "points" else None, variant_ecc=a.variant_ecc, variant=a.variant,
               xr_variant=a.xr_variant, sched=a.sched)
    recs = []
    for i in range(a.runs):
        r = run_once(a, a.timeout)
        if r["exit_code"] != 0:
            return dict(cfg, status="aborted_rss" if r["rss_aborted"] else "failed", error=r.get("error"),
                        wall_s_at_abort=r["wall_s"], peak_rss_mb_at_abort=r["peak_rss_sum_bytes"] / 2**20)
        recs.append(r)
        if r["wall_s"] > a.slow_limit:
            cfg["single_run"] = True
            break
    out = dict(cfg, status="ok", runs=len(recs), wall_s=summ([r["wall_s"] for r in recs]),
               cpu_s=summ([r["cpu_s"] for r in recs]),
               cpu_util=summ([r["cpu_s"] / r["wall_s"] for r in recs]),
               peak_rss_sum_mb=summ([r["peak_rss_sum_bytes"] / 2**20 for r in recs]),
               phases_wall_s={k: summ([r["phases_wall_s"].get(k, 0) for r in recs])
                              for k in sorted({k for r in recs for k in r["phases_wall_s"]})},
               result=recs[-1]["result"], extra=recs[-1]["extra"], env=recs[-1]["env"])
    return out


def against_file_longitudes(a, out):
    """`out` (eccodes-python) against an untimed sequential run of gribtoarrow with `longitudes="file"`: eccodes gives
    the longitudes the file stores, gribtoarrow by default (and in the timed runs) moves them to -180..180."""
    import verify_parallel as V
    g = argparse.Namespace(**{**vars(a), "tool": "seq_gta", "workers": 1})
    before = os.environ.get("GRIBTOARROW_LONGITUDES")
    os.environ["GRIBTOARROW_LONGITUDES"] = "file"
    try:
        r = run_once(g, a.timeout)
    finally:
        if before is None:
            del os.environ["GRIBTOARROW_LONGITUDES"]
        else:
            os.environ["GRIBTOARROW_LONGITUDES"] = before
    try:
        return V.identical(out, out_path(g)) if r["exit_code"] == 0 else dict(identical=False, why=r.get("error"))
    finally:
        cleanup_outputs(g)


def verify_config(a, entry):
    """Compare the (last run's) output with the same tool's sequential output, and the family against gribtoarrow."""
    import verify_parallel as V
    out = out_path(a)
    if not out.exists():
        return None
    fam = family_of(a.tool)
    v = {}
    ref = ref_path(a, fam)
    if a.tool in ("seq_gta", "seq_ecc", "seq_xr") or (a.tool == "xrc" and a.variant == "eager"):
        shutil.move(str(out), str(ref))            # keep as the reference for the family
        out = ref
    elif a.tool.startswith("gta_export"):
        v["vs_own_sequential"] = V.export_identical(out, ref, a.scenario) if ref.exists() else "no reference"
    elif a.tool != "xrc" or a.variant not in ("info", "dataframe"):
        v["vs_own_sequential"] = V.identical(out, ref) if ref.exists() else "no reference"
    if a.tool == "seq_ecc" and a.scenario == "decode":
        v["vs_gribtoarrow_sequential"] = against_file_longitudes(a, out)
    if a.tool == "seq_ecc" and a.scenario == "points":
        g = ref_path(a, "gta")
        if g.exists():
            v["vs_gribtoarrow_sequential"] = V.cross_points(g, out)
    return v


def cleanup_outputs(a):
    out = out_path(a)
    if out.is_dir():
        shutil.rmtree(out, ignore_errors=True)
    else:
        out.unlink(missing_ok=True)


# ------------------------------------------------------------------------------------------------------------
# plans
# ------------------------------------------------------------------------------------------------------------
def make_args(**kw):
    d = dict(tool="seq_gta", scenario="decode", dataset="gfs", workers=1, n=POINTS_N, variant_ecc="kdtree",
             variant="", xr_variant="", sched="threads", runs=3, slow_limit=100.0, timeout=3000.0, rss_limit_gb=12.0)
    d.update(kw)
    return argparse.Namespace(**d)


def plan(ds, sc):
    P = [("seq_gta", 1)]
    P += [("gta_map", w) for w in (1, 2, 4, 8)] + [("gta_parts", w) for w in (1, 2, 4, 8)]
    P += [("gta_export", w) for w in (1, 2, 4, 8)] + [("gta_export_single", w) for w in (1, 2, 4, 8)]
    P += [("seq_ecc", 1)] + [("ecc_proc", w) for w in (1, 2, 4, 8)] + [("ecc_thr", w) for w in (1, 2, 4, 8)]
    P += [("seq_xr", 1)] + [("xr_thr", w) for w in (1, 2, 4, 8)] + [("xr_dist", w) for w in (1, 2, 4, 8)]
    return P


def matrix(args):
    RES.mkdir(parents=True, exist_ok=True)
    path = RES / f"{args.dataset}_{args.scenario}.json"
    doc = json.loads(path.read_text()) if path.exists() else dict(entries=[])
    done = {(e["tool"], e["workers"], e["variant_ecc"]) for e in doc["entries"] if e["status"] != "failed"}
    skip = set(args.skip.split(",")) if args.skip else set()
    only = set(args.only.split(",")) if args.only else None
    variants = [("seq_gta", "kdtree")]
    for tool, w in plan(args.dataset, args.scenario):
        if tool in skip or (only and tool not in only):
            continue
        for ve in (args.ecc_variants.split(",") if tool.endswith(("ecc", "ecc_proc", "ecc_thr")) or tool == "seq_ecc" else ["kdtree"]):
            if (tool, w, ve) in done:
                continue
            a = make_args(tool=tool, scenario=args.scenario, dataset=args.dataset, workers=w, variant_ecc=ve,
                          runs=args.runs, slow_limit=args.slow_limit)
            t0 = time.time()
            print(f"[{time.strftime('%H:%M:%S')}] {args.dataset} {args.scenario} {tool} w={w} ecc={ve}", flush=True)
            e = run_config(a)
            if e["status"] == "ok":
                e["verify"] = verify_config(a, e)
            cleanup_outputs(a) if tool not in ("seq_gta", "seq_ecc", "seq_xr") else cleanup_outputs(a)
            doc["entries"].append(e)
            path.write_text(json.dumps(doc, indent=1))
            wl = e.get("wall_s")
            print(f"   -> {e['status']} {round(wl['median'], 2) if isinstance(wl, dict) else ''}s "
                  f"verify={json.dumps(e.get('verify'))[:160]} ({time.time() - t0:.0f}s)", flush=True)


def common_args(p):
    p.add_argument("--tool", default="seq_gta")
    p.add_argument("--scenario", choices=("decode", "points"), required=True)
    p.add_argument("--dataset", choices=("gfs", "hrrr", "multi", "mixed"), required=True)
    p.add_argument("--workers", type=int, default=1)
    p.add_argument("--n", type=int, default=POINTS_N)
    p.add_argument("--variant-ecc", default="kdtree", choices=("kdtree", "reuse"))
    p.add_argument("--variant", default="")
    p.add_argument("--xr-variant", default="")
    p.add_argument("--sched", default="threads")


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    w = sub.add_parser("worker")
    common_args(w)
    w.add_argument("--result")
    r = sub.add_parser("run")
    common_args(r)
    for p in (r,):
        p.add_argument("--runs", type=int, default=3)
        p.add_argument("--slow-limit", type=float, default=100.0)
        p.add_argument("--timeout", type=float, default=3000.0)
        p.add_argument("--rss-limit-gb", type=float, default=12.0)
        p.add_argument("--verify", action="store_true")
    x = sub.add_parser("xrc")      # xarray chunk experiments: --variant eager|auto|permsg|literal|info|dataframe
    common_args(x)
    x.set_defaults(tool="xrc")
    x.add_argument("--runs", type=int, default=1)
    x.add_argument("--slow-limit", type=float, default=0.0)
    x.add_argument("--timeout", type=float, default=3000.0)
    x.add_argument("--rss-limit-gb", type=float, default=12.0)
    m = sub.add_parser("matrix")
    m.add_argument("--dataset", required=True)
    m.add_argument("--scenario", required=True)
    m.add_argument("--only")
    m.add_argument("--skip")
    m.add_argument("--runs", type=int, default=3)
    m.add_argument("--slow-limit", type=float, default=100.0)
    m.add_argument("--ecc-variants", default="kdtree")
    a = ap.parse_args()
    if a.cmd == "worker":
        Path(a.result).write_text(json.dumps(worker(a)))
    elif a.cmd == "matrix":
        matrix(a)
    else:
        RES.mkdir(parents=True, exist_ok=True)
        e = run_config(a)
        if e["status"] == "ok" and (a.cmd == "run" and a.verify or a.cmd == "xrc"):
            e["verify"] = verify_config(a, e)
        if a.cmd == "xrc":
            f = RES / "xrc.json"
            doc = json.loads(f.read_text()) if f.exists() else dict(entries=[])
            doc["entries"].append(e)
            f.write_text(json.dumps(doc, indent=1))
        print(json.dumps(e, indent=1))


if __name__ == "__main__":
    main()
