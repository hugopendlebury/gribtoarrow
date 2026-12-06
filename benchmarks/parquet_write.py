#!/usr/bin/env python
"""Benchmark: end-to-end GRIB -> Parquet, baseline (one serial writer) vs `GribReader.to_parquet` options.

Every measurement runs in a fresh process (``worker`` mode); ``matrix`` runs each config REPEATS times and takes the
median wall time (peak RSS of that run, output size). The output goes to a scratch directory that is deleted after
each run.

    python parquet_write.py matrix --data DIR --out SCRATCH [--datasets hrrr_f00.grib2,...] [--workers 1,2,4,8]
                                   [--variants baseline,par,...] [--json results/parquet_write.json]
    python parquet_write.py worker --variant par --dataset FILE --workers 8 --out SCRATCH     (one run, prints JSON)

Run it only on an otherwise idle machine (it refuses if ``run_parallel.py`` is running, unless --force).
"""
from __future__ import annotations

import argparse
import itertools
import json
import os
import resource
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

REPEATS = 3

# name -> (description, kwargs for to_parquet or None for a special runner)
VARIANTS: dict[str, tuple[str, dict | None]] = {
    "baseline": ("sequential decode, one ParquetWriter, zstd 3 (the current way)", None),
    "single": ("to_parquet(single_file=True): parallel decode, one writer, zstd 3", {"single_file": True}),
    "single_bss": ("to_parquet(single_file=True), BSS floats", {"single_file": True, "byte_stream_split": True}),
    "par": ("to_parquet: a writer per thread, zstd 3, default encodings", {}),
    "par_bss": ("to_parquet, BYTE_STREAM_SPLIT floats", {"byte_stream_split": True}),
    "par_zstd1": ("to_parquet, zstd level 1", {"compression_level": 1}),
    "par_lz4": ("to_parquet, lz4", {"compression": "lz4"}),
    "par_snappy": ("to_parquet, snappy", {"compression": "snappy"}),
    "par_none": ("to_parquet, uncompressed", {"compression": "none"}),
    "par_f32": ("to_parquet, Values as float32 (lossy)", {"float32": True}),
    "part": ("to_parquet, partitioned by shortName/typeOfLevel/level", {"partition_by": ["shortName", "typeOfLevel", "level"]}),
    "norm": ("to_parquet, normalized layout (grid + values)", {"layout": "normalized"}),
    "norm_f32": ("normalized layout, float32 values", {"layout": "normalized", "float32": True}),
    "dataset": ("pyarrow.dataset.write_dataset fed from reader.map, hive by shortName", None),
}
DEFAULT_VARIANTS = ["baseline", "single", "par", "par_bss", "par_zstd1", "par_lz4", "par_snappy", "par_f32", "part", "norm"]


def _size(path: Path) -> int:
    if path.is_file():
        return path.stat().st_size
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file())


def _baseline(reader, out: Path) -> tuple[int, int]:
    import pyarrow.parquet as pq

    from gribtoarrow._reader import _message_table

    writer = None
    rows = 0
    for m in reader:
        table = _message_table(m, False)
        if writer is None:
            writer = pq.ParquetWriter(str(out), table.schema, compression="zstd", compression_level=3)
        writer.write_table(table, row_group_size=len(table))
        rows += len(table)
    if writer is not None:
        writer.close()
    return rows, 0


def _dataset(reader, out: Path, workers: int) -> tuple[int, int]:
    import pyarrow as pa
    import pyarrow.dataset as ds

    from gribtoarrow._reader import _message_table

    tables = reader.map(lambda m: _message_table(m, False), max_workers=workers)
    first = next(tables)
    rows = 0

    def batches():
        nonlocal rows
        for table in itertools.chain([first], tables):
            rows += len(table)
            yield from table.to_batches()

    ds.write_dataset(pa.RecordBatchReader.from_batches(first.schema, batches()), str(out), format="parquet",
                     partitioning=["shortName"], partitioning_flavor="hive", use_threads=True,
                     file_options=ds.ParquetFileFormat().make_write_options(compression="zstd", compression_level=3),
                     max_rows_per_group=1_000_000)
    return rows, 0


def worker(args: argparse.Namespace) -> None:
    from gribtoarrow import GribReader

    out = Path(args.out) / f"run-{os.getpid()}"
    out.parent.mkdir(parents=True, exist_ok=True)
    reader = GribReader(args.dataset)
    desc, kwargs = VARIANTS[args.variant]
    target = out.with_suffix(".parquet") if args.variant in ("baseline", "single", "single_bss") else out
    t0 = time.perf_counter()
    if args.variant == "baseline":
        rows, _ = _baseline(reader, target)
    elif args.variant == "dataset":
        rows, _ = _dataset(reader, target, args.workers)
    else:
        assert kwargs is not None
        rows = reader.to_parquet(target, max_workers=args.workers, **kwargs).rows
    seconds = time.perf_counter() - t0
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss  # bytes on macOS, KiB on Linux
    rss_mb = rss / 2**20 if sys.platform == "darwin" else rss / 1024
    size = _size(target)
    if target.is_dir():
        shutil.rmtree(target)
    else:
        target.unlink()
    print(json.dumps({"seconds": seconds, "rss_mb": rss_mb, "bytes": size, "rows": rows}))


def matrix(args: argparse.Namespace) -> None:
    if not args.force and subprocess.run(["pgrep", "-f", "run_parallel.py"], capture_output=True).returncode == 0:
        sys.exit("run_parallel.py is running: refusing to benchmark on a busy machine (--force to override)")
    results = []
    for dataset in args.datasets.split(","):
        path = str(Path(args.data) / dataset)
        for variant in args.variants.split(","):
            counts = [1] if variant == "baseline" else [int(w) for w in args.workers.split(",")]
            for workers in counts:
                runs = []
                for _ in range(REPEATS):
                    cmd = [sys.executable, __file__, "worker", "--variant", variant, "--dataset", path,
                           "--workers", str(workers), "--out", args.out]
                    proc = subprocess.run(cmd, capture_output=True, text=True)
                    if proc.returncode:
                        sys.exit(f"{variant} on {dataset} failed:\n{proc.stderr}")
                    runs.append(json.loads(proc.stdout.strip().splitlines()[-1]))
                median = sorted(runs, key=lambda r: r["seconds"])[len(runs) // 2]
                entry = {"dataset": dataset, "variant": variant, "workers": workers,
                         "seconds": statistics.median(r["seconds"] for r in runs), "all_seconds": [r["seconds"] for r in runs],
                         "rss_mb": median["rss_mb"], "mb": median["bytes"] / 1e6, "rows": median["rows"]}
                results.append(entry)
                print(f"{dataset:24s} {variant:12s} w={workers} {entry['seconds']:7.2f} s  {entry['rss_mb']:7.0f} MB RSS  "
                      f"{entry['mb']:8.1f} MB out", flush=True)
    if args.json:
        Path(args.json).parent.mkdir(parents=True, exist_ok=True)
        Path(args.json).write_text(json.dumps(results, indent=1))
    # speedup vs the baseline of each dataset
    base = {r["dataset"]: r["seconds"] for r in results if r["variant"] == "baseline"}
    print("\nspeedup vs baseline (sequential + one writer):")
    for r in results:
        if r["dataset"] in base:
            print(f"{r['dataset']:24s} {r['variant']:12s} w={r['workers']} {base[r['dataset']] / r['seconds']:5.2f}x")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="mode", required=True)
    m = sub.add_parser("matrix")
    m.add_argument("--data", required=True)
    m.add_argument("--out", required=True)
    m.add_argument("--datasets", default="hrrr_f00.grib2,gfs_subset.grib2,multi_grid_mixed.grib2,mixed_types.grib")
    m.add_argument("--workers", default="1,2,4,8")
    m.add_argument("--variants", default=",".join(DEFAULT_VARIANTS))
    m.add_argument("--json")
    m.add_argument("--force", action="store_true")
    w = sub.add_parser("worker")
    w.add_argument("--variant", required=True, choices=sorted(VARIANTS))
    w.add_argument("--dataset", required=True)
    w.add_argument("--workers", type=int, default=1)
    w.add_argument("--out", required=True)
    args = parser.parse_args()
    (matrix if args.mode == "matrix" else worker)(args)


if __name__ == "__main__":
    main()
