"""TensorStore (Python) implementations of the Zarr benchmark scenarios.

TensorStore has no coordinate labels: it is given the integer indices of the first hour (hours since 1900-01-01) and of
the nearest grid cells (arithmetic on the regular 0.25 degree grid), which is what the other tools compute from the
coordinates.  Reads use the default context (all cores for decoding, 32 concurrent HTTP requests).
"""
from __future__ import annotations

import numpy as np

from zbench_common import (SCENARIOS, START, grid_lat_lon, hour_index, long_table, nearest_cell, parquet_writer,
                           point_set, save_field, save_points, source_url)


def _spec(source, url, name):
    if source == "net":
        return {"driver": "zarr", "kvstore": {"driver": "http", "base_url": url + "/", "path": name + "/"}}
    return {"driver": "zarr", "kvstore": {"driver": "file", "path": f"{url}/{name}/"}}


def _metrics():
    import tensorstore as ts
    requests = nbytes = 0
    for m in ts.experimental_collect_matching_metrics("/tensorstore/http"):
        vals = m.get("values") or m.get("value")
        if m["name"] == "/tensorstore/http/request_completed":
            requests = int(vals[0]["value"])
        if m["name"] == "/tensorstore/http/response_bytes":
            nbytes = int(round(vals[0]["mean"] * vals[0]["count"]))
    return dict(requests=requests, bytes=nbytes)


def run(tool, scenario, source, hours, out, t):
    import tensorstore as ts
    sc = SCENARIOS[scenario]
    url = source_url(source)
    t0 = hour_index(START)
    with t.phase("open"):
        arrays = {name: ts.open(_spec(source, url, name)).result() for name in sc["variables"]}
    info: dict = {}
    if sc["kind"] == "field":
        with t.phase("read"):
            values = arrays[sc["variables"][0]][t0].read().result()
        save_field(out, values)
    elif sc["kind"] == "parquet":
        info = _parquet(arrays, sc, hours, t0, out, t)
    else:
        lat, lon = point_set(sc["points"])
        arr = arrays[sc["variables"][0]]
        with t.phase("read"):
            li, oi = nearest_cell(lat, lon)
            window = arr[t0:t0 + hours]
            if arr.ndim == 3:                       # (time, lat, lon) -> (p, time)
                got = window.vindex[:, li, oi].read().result()
                assert got.shape == (len(lat), hours), got.shape
                values = got.T
            else:                                   # (time, level, lat, lon) -> (p, time, level) -> (time, level, p)
                got = window.vindex[:, :, li, oi].read().result()
                assert got.shape == (len(lat), hours, arr.shape[1]), got.shape
                values = got.transpose(1, 2, 0)
        glat, glon = grid_lat_lon()
        save_points(out, values, glat[li], glon[oi])
    info["net"] = _metrics() if source == "net" else None
    return info


def _parquet(arrays, sc, hours, t0, out, t):
    with t.phase("read"):
        futures = {name: arrays[name][t0:t0 + hours].read() for name in sc["variables"]}  # all reads in flight at once
        loaded = {name: f.result() for name, f in futures.items()}
    from zbench_common import hours_range
    rows = fields = 0
    writer = None
    for name in sc["variables"]:
        for i, when in enumerate(hours_range(hours)):
            with t.phase("write"):
                table = long_table(name, when, loaded[name][i])
                if writer is None:
                    writer = parquet_writer(out, table.schema)
                writer.write_table(table, row_group_size=table.num_rows)
            rows += table.num_rows
            fields += 1
    writer.close()
    return dict(rows=rows, fields=fields)
