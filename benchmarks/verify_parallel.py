"""Equivalence helpers for the parallel benchmark: parallel output vs the same tool's sequential output, bit for bit.

An output is a Parquet file or a directory of part files; both are read as the sequence of their row groups (one
row group per message in every tool), so the comparison streams and never holds a whole output in memory."""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


def row_groups(path):
    path = Path(path)
    files = sorted(path.glob("*.parquet")) if path.is_dir() else [path]
    for f in files:
        pf = pq.ParquetFile(f)
        for i in range(pf.num_row_groups):
            t = pf.read_row_group(i)
            if len(t):
                yield t


def _col_equal(a, b):
    a, b = a.combine_chunks(), b.combine_chunks()
    if pa.types.is_floating(a.type):
        if a.null_count != b.null_count or not a.is_null().equals(b.is_null()):
            return False
        x = a.fill_null(0).to_numpy(zero_copy_only=False).astype(np.float64)
        y = b.fill_null(0).to_numpy(zero_copy_only=False).astype(np.float64)
        return bool(np.array_equal(x.view(np.int64), y.view(np.int64)))
    return a.equals(b)


def tables_equal(a, b):
    return a.schema.equals(b.schema) and a.num_rows == b.num_rows and all(
        _col_equal(a[c], b[c]) for c in a.column_names)


def identical(path_a, path_b):
    """Row for row, bit for bit (floats compared as int64 bit patterns, null masks equal)."""
    ga, gb = row_groups(path_a), row_groups(path_b)
    n = rows = 0
    for ta, tb in zip(ga, gb):
        n += 1
        rows += len(ta)
        if not tables_equal(ta, tb):
            return dict(identical=False, message=n, rows=rows, why="content differs")
    if next(ga, None) is not None or next(gb, None) is not None:
        return dict(identical=False, message=n, rows=rows, why="different number of messages")
    return dict(identical=True, messages=n, rows=rows)


def cross_points(path_a, path_b):
    """Nearest point output of two tools: same (msg_index, loc_id) rows; per row the chosen grid point (lat, lon
    normalised to -180..180) and value must agree, except for exact distance ties (reported separately)."""
    def norm(x):
        return (np.asarray(x, np.float64) + 180.0) % 360.0 - 180.0
    st = dict(messages=0, rows=0, same_point=0, tie=0, wrong=0, value_mismatch=0, id_mismatch=0)
    for ta, tb in zip(row_groups(path_a), row_groups(path_b)):
        st["messages"] += 1
        if ta["msg_index"][0].as_py() != tb["msg_index"][0].as_py() or not ta["loc_id"].equals(tb["loc_id"]):
            st["id_mismatch"] += 1
            continue
        st["rows"] += len(ta)
        g = lambda t, c: t[c].combine_chunks().to_numpy(zero_copy_only=False)  # noqa: E731
        d_lat = np.abs(g(ta, "nearest_lat") - g(tb, "nearest_lat")) < 1e-9
        d_lon = np.abs(norm(g(ta, "nearest_lon")) - norm(g(tb, "nearest_lon"))) < 1e-9
        same = d_lat & d_lon
        dist_close = np.abs(g(ta, "distance_km") - g(tb, "distance_km")) < 1e-6
        st["same_point"] += int(same.sum())
        st["tie"] += int((~same & dist_close).sum())
        st["wrong"] += int((~same & ~dist_close).sum())
        va = ta["value"].combine_chunks().fill_null(float("nan")).to_numpy(zero_copy_only=False)
        vb = tb["value"].combine_chunks().fill_null(float("nan")).to_numpy(zero_copy_only=False)
        st["value_mismatch"] += int((same & (va.view(np.int64) != vb.view(np.int64))).sum())
    st["ok"] = st["wrong"] == 0 and st["value_mismatch"] == 0 and st["id_mismatch"] == 0
    return st
