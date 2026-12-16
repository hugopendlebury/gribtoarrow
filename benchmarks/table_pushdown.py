#!/usr/bin/env python
"""Benchmark: pushdown and streaming of `TableReader` (issue #43, phase 5), against the same reader with them off.

An export is built once under ``--data`` (synthetic fields on a regular grid, in the long layout partitioned by variable and in
the normalized layout; or the fields of a GRIB file with ``--grib``). Every measurement runs in a fresh process (``worker``
mode) so the Arrow pool and the RSS are those of that run: ``matrix`` runs each case REPEATS times and takes the median wall
time. It prints, per case, the time, the rows the reader pulled off the source (``rows_read``), the scans, the peak Arrow memory
(``pyarrow`` default pool, the largest it reached) and the peak RSS.

    python table_pushdown.py matrix --data DIR [--fields 480] [--points 20000] [--grib FILE] [--json results/table_pushdown.json]
    python table_pushdown.py worker --case where_pushed --data DIR     (one run, prints JSON)

Cases (the work of each is to pass every selected field through ``map``, taking its row count, so the results are not kept):

    full_read        open_table(long).map(...): the whole table is read first (stream=False), as before phase 5
    where_off        .where(variable, valid_time slice) with the pushdown off: reads everything, drops fields after
    where_pushed     the same where, pushed to the scan of the partitioned export (the other directories are not opened)
    where_pushed_long    the same, on the one-file long export (row group statistics and a row filter)
    spatial_off      normalized export, with_locations(stations).to_table(), whole values/ read first
    spatial_pushed   the same, only the rows of the points the locations need
    stream_iter      long export, stream=True: a window of fields at a time (a first pass finds the fields)
    stream_where     stream=True with the where pushed into both passes
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import random
import resource
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

REPEATS = 3
CASES = [
    "full_read",
    "where_off",
    "where_pushed",
    "where_pushed_long",
    "spatial_off",
    "spatial_pushed",
    "stream_iter",
    "stream_where",
]

VARIABLES = ["2t", "10u", "10v", "msl", "tp", "sp"]


def build(data: Path, fields: int, points: int, grib: str | None) -> None:
    """The exports the cases read: ``long`` (hive partitioned by shortName), ``single`` (one file) and ``norm``."""
    if (data / "norm" / "values").exists():
        return
    import pyarrow as pa
    import pyarrow.parquet as pq

    import gribtoarrow

    shutil.rmtree(data, ignore_errors=True)
    data.mkdir(parents=True)
    if grib:
        reader = gribtoarrow.GribReader(grib)
        reader.to_parquet(str(data / "long"), partition_by=["shortName"])
        reader.to_parquet(str(data / "single"), single_file=True)
        reader.to_parquet(str(data / "norm"), layout="normalized")
        return
    nj = max(2, int(points**0.5))
    ni = max(2, points // nj)
    n = nj * ni
    lat = pa.array([50.0 + 0.1 * j for j in range(nj) for _ in range(ni)])
    lon = pa.array([5.0 + 0.1 * i for _ in range(nj) for i in range(ni)])
    rng = random.Random(1)
    start = datetime.datetime(2024, 3, 15)
    (data / "norm" / "grid").mkdir(parents=True)
    (data / "norm" / "values").mkdir(parents=True)
    pq.write_table(
        pa.table({"grid_id": pa.array([1] * n, pa.int64()), "point": pa.array(range(n), pa.uint32()), "Latitudes": lat, "Longitudes": lon}),
        data / "norm" / "grid" / "grid.parquet",
    )
    batch = 8
    writer_long = None
    for first in range(0, fields, batch):
        ids = list(range(first, min(fields, first + batch)))
        identity = {
            "message_id": [i for i in ids for _ in range(n)],
            "shortName": [VARIABLES[i % len(VARIABLES)] for i in ids for _ in range(n)],
            "parameterId": [100 + i % len(VARIABLES) for i in ids for _ in range(n)],
            "step": [(i // len(VARIABLES)) % 24 for i in ids for _ in range(n)],
            "level": [float(i % 3) * 100 for i in ids for _ in range(n)],
            "datetime": [start + datetime.timedelta(hours=(i // len(VARIABLES)) % 24) for i in ids for _ in range(n)],
        }
        values = pa.array([rng.random() * 40 - 10 for _ in range(len(ids) * n)])
        schema_types = {
            "message_id": pa.int64(),
            "shortName": pa.string(),
            "parameterId": pa.int32(),
            "step": pa.int64(),
            "level": pa.float64(),
            "datetime": pa.timestamp("us"),
        }
        base = pa.table({k: pa.array(v, schema_types[k]) for k, v in identity.items()})
        long = base.append_column("Latitudes", pa.concat_arrays([lat] * len(ids))).append_column(
            "Longitudes", pa.concat_arrays([lon] * len(ids))
        ).append_column("Values", values)
        norm = base.append_column("grid_id", pa.array([1] * long.num_rows, pa.int64())).append_column(
            "point", pa.array(list(range(n)) * len(ids), pa.uint32())
        ).append_column("Values", values)
        pq.write_table(norm, data / "norm" / "values" / f"v{first:06d}.parquet", row_group_size=n)
        pq.write_to_dataset(long, data / "long", partition_cols=["shortName"], basename_template=f"part-{first:06d}-{{i}}.parquet")
        if writer_long is None:
            (data / "single").mkdir()
            writer_long = pq.ParquetWriter(data / "single" / "single.parquet", long.schema)
        writer_long.write_table(long, row_group_size=n)
    if writer_long is not None:
        writer_long.close()


def stations(count: int = 100):
    import pyarrow as pa

    rng = random.Random(7)
    return pa.table(
        {
            "name": [f"s{i}" for i in range(count)],
            "lat": [rng.uniform(50.2, 56.0) for _ in range(count)],
            "lon": [rng.uniform(5.2, 11.0) for _ in range(count)],
        }
    )


def run_case(case: str, data: Path) -> dict:
    import pyarrow as pa

    import gribtoarrow

    where = {"variable": ["2t", "msl"], "valid_time": slice(datetime.datetime(2024, 3, 15, 2), datetime.datetime(2024, 3, 15, 8))}
    rows_out = 0
    start = time.perf_counter()
    if case == "full_read":
        reader = gribtoarrow.open_table(data / "long", stream=False)
        rows_out = sum(reader.map(lambda f: f.get_data().num_rows))
    elif case in ("where_off", "where_pushed"):
        reader = gribtoarrow.open_table(data / "long", stream=False)
        reader._pushdown = case == "where_pushed"
        rows_out = sum(reader.where(**where).map(lambda f: f.get_data().num_rows))
    elif case == "where_pushed_long":
        reader = gribtoarrow.open_table(data / "single", stream=False)
        rows_out = sum(reader.where(**where).map(lambda f: f.get_data().num_rows))
    elif case in ("spatial_off", "spatial_pushed"):
        reader = gribtoarrow.open_table(data / "norm", stream=False)
        reader._pushdown = case == "spatial_pushed"
        rows_out = reader.with_locations(stations(), neighbours=4).to_table().num_rows
    elif case in ("stream_iter", "stream_where"):
        reader = gribtoarrow.open_table(data / "long", stream=True)
        if case == "stream_where":
            reader = reader.where(**where)
        rows_out = sum(reader.map(lambda f: f.get_data().num_rows))
    else:
        raise SystemExit(f"unknown case {case!r}")
    seconds = time.perf_counter() - start
    peak_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform != "darwin":
        peak_rss *= 1024
    return {
        "case": case,
        "seconds": round(seconds, 3),
        "rows_read": reader.rows_read,
        "index_rows": reader.index_rows,
        "scans": reader.scans,
        "rows_out": rows_out,
        "arrow_peak_mb": round(pa.default_memory_pool().max_memory() / 1e6, 1),
        "rss_peak_mb": round(peak_rss / 1e6, 1),
    }


def matrix(args: argparse.Namespace) -> None:
    data = Path(args.data)
    build(data, args.fields, args.points, args.grib)
    results = []
    cases = args.cases.split(",") if args.cases else CASES
    print(f"{'case':20} {'seconds':>8} {'rows_read':>11} {'index_rows':>11} {'scans':>5} {'rows_out':>10} {'arrow MB':>9} {'rss MB':>8}")
    for case in cases:
        runs = []
        for _ in range(REPEATS):
            out = subprocess.run(
                [sys.executable, __file__, "worker", "--case", case, "--data", str(data)],
                capture_output=True,
                text=True,
                check=True,
                env={**os.environ, "PYTHONHASHSEED": "0"},
            )
            runs.append(json.loads(out.stdout.strip().splitlines()[-1]))
        median = dict(runs[0])
        median["seconds"] = round(statistics.median(r["seconds"] for r in runs), 3)
        median["arrow_peak_mb"] = max(r["arrow_peak_mb"] for r in runs)
        median["rss_peak_mb"] = max(r["rss_peak_mb"] for r in runs)
        results.append(median)
        print(
            f"{case:20} {median['seconds']:8.2f} {median['rows_read']:11d} {median['index_rows']:11d} {median['scans']:5d} "
            f"{median['rows_out']:10d} {median['arrow_peak_mb']:9.1f} {median['rss_peak_mb']:8.1f}"
        )
    if args.json:
        Path(args.json).parent.mkdir(parents=True, exist_ok=True)
        Path(args.json).write_text(json.dumps(results, indent=2))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="mode", required=True)
    m = sub.add_parser("matrix")
    m.add_argument("--data", required=True)
    m.add_argument("--fields", type=int, default=480)
    m.add_argument("--points", type=int, default=20000)
    m.add_argument("--grib")
    m.add_argument("--cases")
    m.add_argument("--json")
    w = sub.add_parser("worker")
    w.add_argument("--case", required=True)
    w.add_argument("--data", required=True)
    args = parser.parse_args()
    if args.mode == "matrix":
        matrix(args)
    else:
        print(json.dumps(run_case(args.case, Path(args.data))))


if __name__ == "__main__":
    main()
