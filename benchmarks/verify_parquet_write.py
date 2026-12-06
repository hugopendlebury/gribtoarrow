#!/usr/bin/env python
"""Check that `GribReader.to_parquet` output reads back to exactly what `to_table` / `get_data` give, per message.

    python verify_parquet_write.py FILE SCRATCH_DIR [--every N]

Writes the long dataset (4 workers), the normalized dataset and a single file, then for every N-th message compares the
rows read back (filtered on message_id) with the message's own table, and checks the total row count of all messages.
Messages are compared one at a time so that files of hundreds of millions of rows need little memory.
"""
from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

from gribtoarrow import GribReader
from gribtoarrow._reader import _message_table


def plain(t: pa.Table) -> pa.Table:
    cols = [c.combine_chunks().dictionary_decode() if pa.types.is_dictionary(c.type) else c.combine_chunks()
            for c in t.columns]
    return pa.Table.from_arrays(cols, names=t.column_names)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("file")
    p.add_argument("scratch")
    p.add_argument("--every", type=int, default=1)
    a = p.parse_args()
    scratch = Path(a.scratch) / "verify"
    shutil.rmtree(scratch, ignore_errors=True)
    scratch.mkdir(parents=True)
    long_ = scratch / "long"
    norm = scratch / "norm"
    single = scratch / "single.parquet"
    r1 = GribReader(a.file).to_parquet(long_, max_workers=4)
    r2 = GribReader(a.file).to_parquet(norm, max_workers=4, layout="normalized")
    r3 = GribReader(a.file).to_parquet(single, max_workers=4, single_file=True)
    assert r1.rows == r2.rows == r3.rows and r1.messages == r2.messages == r3.messages, (r1.rows, r2.rows, r3.rows)
    d_long = ds.dataset(str(long_), format="parquet", partitioning=None)
    d_val = ds.dataset(str(norm / "values"), format="parquet", partitioning=None)
    d_grid = ds.dataset(str(norm / "grid"), format="parquet", partitioning=None)
    d_single = ds.dataset(str(single), format="parquet")
    total = checked = 0
    for i, m in enumerate(GribReader(a.file)):
        expected = _message_table(m, False)
        total += expected.num_rows
        if i % a.every:
            continue
        mid = expected["message_id"][0].as_py()
        flt = pc.field("message_id") == mid
        for label, got in (("long", d_long.to_table(filter=flt)), ("single", d_single.to_table(filter=flt))):
            assert plain(got).equals(plain(expected)), f"message {mid}: {label} differs"
        vals = d_val.to_table(filter=flt).sort_by("point")
        gids = pc.unique(vals["grid_id"]).to_pylist()
        assert len(gids) == 1
        grid = d_grid.to_table(filter=pc.field("grid_id") == gids[0]).sort_by("point")
        assert vals["point"].equals(grid["point"])
        rebuilt = expected.select([n for n in expected.column_names if n not in ("Latitudes", "Longitudes", "Values")])
        rebuilt = rebuilt.append_column("Latitudes", grid["Latitudes"]).append_column("Longitudes", grid["Longitudes"]) \
            .append_column("Values", vals["Values"])
        assert plain(rebuilt).equals(plain(expected)), f"message {mid}: normalized differs"
        checked += 1
    assert total == r1.rows, (total, r1.rows)
    print(f"OK {a.file}: {r1.messages} messages, {total} rows; {checked} messages compared (long, single file, normalized)")
    shutil.rmtree(scratch, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
