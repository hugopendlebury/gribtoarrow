#!/usr/bin/env python3
"""Which memory allocator should `GribReader.to_parquet` run with? Time and peak memory, a fresh process per run (Linux).

  python allocator.py run --out results.jsonl [--runs 5]     the whole matrix, variants interleaved
  python allocator.py one DATASET SCENARIO WORKERS POOL      one export in this process, prints JSON

Peak memory is the kernel's own high-water mark of the resident set (VmHWM), reset just before the export, so it holds
what Python and the libraries use before it starts (`start_mb`) but not the peak of reading the locations.
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import resource
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

LINUX = sys.platform.startswith("linux")
MIB = 2**20
# name: (environment, pool set from Python)
VARIANTS = {
    "default": ({}, ""),
    "system": ({"ARROW_DEFAULT_MEMORY_POOL": "system"}, ""),
    "jemalloc": ({"ARROW_DEFAULT_MEMORY_POOL": "jemalloc"}, ""),
    # what a library could do by itself: pa.set_memory_pool(pa.system_memory_pool())
    "set_pool": ({}, "system"),
    "mimalloc_purge0": ({"MIMALLOC_PURGE_DELAY": "0"}, ""),
    # glibc: fewer arenas; or fixed thresholds, which keep big buffers out of the heap (they grow to 32 MB by default)
    "default_arena2": ({"MALLOC_ARENA_MAX": "2"}, ""),
    "default_mmap": ({"MALLOC_MMAP_THRESHOLD_": "131072", "MALLOC_TRIM_THRESHOLD_": "131072"}, ""),
    "system_arena2": ({"ARROW_DEFAULT_MEMORY_POOL": "system", "MALLOC_ARENA_MAX": "2"}, ""),
    "system_mmap": ({"ARROW_DEFAULT_MEMORY_POOL": "system", "MALLOC_MMAP_THRESHOLD_": "131072",
                     "MALLOC_TRIM_THRESHOLD_": "131072"}, ""),
}
GRID_VARIANTS = ("default", "system", "set_pool", "default_mmap", "system_mmap")


def status(key: str) -> float:
    if not LINUX:
        return float("nan")
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith(key + ":"):
            return int(line.split()[1]) / 1024
    raise KeyError(key)


def one(ds: str, scenario: str, workers: int, pool: str) -> dict:
    import pyarrow as pa
    from common import DATASETS, make_locations

    from gribtoarrow import GribReader

    if pool == "system":
        pa.set_memory_pool(pa.system_memory_pool())
    reader = GribReader(str(DATASETS[ds]["path"]))
    if scenario == "points":
        lat, lon = make_locations(ds, 100_000)
        reader = reader.with_locations(pa.table({"lat": pa.array(lat), "lon": pa.array(lon)}))
    out = tempfile.mkdtemp(prefix="alloc", dir=os.environ.get("ALLOC_TMP"))
    try:
        if LINUX:
            Path("/proc/self/clear_refs").write_text("5")  # resets VmHWM
        start = status("VmRSS")
        r0, t0 = resource.getrusage(resource.RUSAGE_SELF), time.perf_counter()
        res = reader.to_parquet(out + "/x", max_workers=workers, compression="zstd", compression_level=3)
        wall = time.perf_counter() - t0
        r1 = resource.getrusage(resource.RUSAGE_SELF)
        peak = status("VmHWM") if LINUX else r1.ru_maxrss / MIB
        end = status("VmRSS")
        size = sum(p.stat().st_size for p in Path(out).rglob("*") if p.is_file())
    finally:
        shutil.rmtree(out)
    default = pa.default_memory_pool()
    return dict(wall_s=wall, cpu_s=r1.ru_utime + r1.ru_stime - r0.ru_utime - r0.ru_stime,
                sys_s=r1.ru_stime - r0.ru_stime, minor_faults=r1.ru_minflt - r0.ru_minflt, start_mb=start,
                peak_mb=peak, end_mb=end, arrow_backend=default.backend_name, arrow_max_mb=default.max_memory() / MIB,
                rows=res.rows, messages=res.messages, parquet_bytes=size, pyarrow=pa.__version__)


def run(out: Path, runs: int, grid_runs: int, datasets: list[str], workers: list[int]) -> None:
    plan = [(ds, "points", w, v, i) for i in range(runs) for ds in datasets for w in workers for v in VARIANTS]
    plan += [("gfs", "grid", 4, v, i) for i in range(grid_runs) for v in GRID_VARIANTS]
    with open(out, "a") as f:
        for n, (ds, scenario, w, v, i) in enumerate(plan):
            env, pool = VARIANTS[v]
            p = subprocess.run([sys.executable, __file__, "one", ds, scenario, str(w), pool or "-"],
                               env={**os.environ, **env}, capture_output=True, text=True)
            rec = dict(dataset=ds, scenario=scenario, workers=w, variant=v, run=i, machine=platform.machine(),
                       cpus=os.cpu_count(), exit_code=p.returncode)
            rec.update(json.loads(p.stdout.splitlines()[-1]) if p.returncode == 0 else dict(error=p.stderr[-2000:]))
            f.write(json.dumps(rec) + "\n")
            f.flush()
            print(f"{n + 1}/{len(plan)} {ds} {scenario} w{w} {v}: "
                  + (f"{rec['wall_s']:.2f} s {rec['peak_mb']:.0f} MB" if p.returncode == 0 else "FAILED " + p.stderr[-300:]),
                  flush=True)


def main() -> None:
    a = argparse.ArgumentParser()
    sub = a.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--out", type=Path, required=True)
    r.add_argument("--runs", type=int, default=5)
    r.add_argument("--grid-runs", type=int, default=3)
    r.add_argument("--datasets", nargs="+", default=["gfs", "hrrr", "multi", "mixed"])
    r.add_argument("--workers", type=int, nargs="+", default=[1, 4, 8])
    o = sub.add_parser("one")
    o.add_argument("dataset")
    o.add_argument("scenario", choices=["points", "grid"])
    o.add_argument("workers", type=int)
    o.add_argument("pool")
    x = a.parse_args()
    if x.cmd == "one":
        print(json.dumps(one(x.dataset, x.scenario, x.workers, x.pool)))
    else:
        run(x.out, x.runs, x.grid_runs, x.datasets, x.workers)


if __name__ == "__main__":
    main()
