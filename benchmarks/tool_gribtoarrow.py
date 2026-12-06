"""gribtoarrow implementations of the benchmark scenarios."""
from __future__ import annotations

import pyarrow as pa

from common import (DATASETS, Timers, is_filter_match, long_schema, long_table, parquet_writer, points_schema,
                    points_table)


def _level(m):
    # tryGetKey returns the *string* "0" instead of the int 0 when the value is 0 (see RESULTS.md, issues found)
    return int(m.tryGetKey("level"))


def _grid(m):
    return f"{int(m.tryGetKey('Ni'))}x{int(m.tryGetKey('Nj'))}"


def _meta(m, i):
    return dict(msg_index=i, edition=m.getEditionNumber(), grid=_grid(m), shortName=m.getShortName(), paramId=m.getParameterId(),
                typeOfLevel=m.tryGetKey("typeOfLevel"), level=_level(m), step=m.getStep(),
                valid_time=m.getObsDate())


def metadata(ds, t: Timers):
    from gribtoarrow import GribReader
    rows = []
    with t.phase("scan"):
        for i, m in enumerate(GribReader(str(DATASETS[ds]["path"]))):
            rows.append(_meta(m, i))
    return rows


def decode(ds, out, t: Timers):
    from gribtoarrow import GribReader
    pred = DATASETS[ds]["decode_pred"]
    n = nm = 0
    w = parquet_writer(out, long_schema())
    for i, m in enumerate(GribReader(str(DATASETS[ds]["path"]))):
        with t.phase("build"):
            meta = _meta(m, i)
            if not pred(*(meta[k] for k in ("shortName", "paramId", "typeOfLevel", "level", "step"))):
                continue
            d = m.getData()  # Latitudes, Longitudes, Values (null for missing)
            tbl = long_table(meta, d["Latitudes"], d["Longitudes"], d["Values"])
        with t.phase("write"):
            w.write_table(tbl, row_group_size=len(tbl))
        n += len(tbl)
        nm += 1
    w.close()
    return dict(rows=n, messages=nm)


def filtered(ds, out, t: Timers):
    from gribtoarrow import GribReader
    n = nm = 0
    w = parquet_writer(out, long_schema())
    for i, m in enumerate(GribReader(str(DATASETS[ds]["path"]))):
        with t.phase("build"):
            if not is_filter_match(ds, m.getShortName(), m.tryGetKey("typeOfLevel"), _level(m)):
                continue
            meta = _meta(m, i)
            d = m.getData()
            tbl = long_table(meta, d["Latitudes"], d["Longitudes"], d["Values"])
        with t.phase("write"):
            w.write_table(tbl, row_group_size=len(tbl))
        n += len(tbl)
        nm += 1
    w.close()
    return dict(rows=n, messages=nm)


def _loc_table(lat, lon):
    return pa.table({"lat": pa.array(lat), "lon": pa.array(lon)})


def points(ds, lat, lon, out, t: Timers, per_message=None, max_messages=0):
    from gribtoarrow import GribReader
    n = nm = 0
    w = parquet_writer(out, points_schema()) if out else None
    import time
    with t.phase("setup"):
        reader = GribReader(str(DATASETS[ds]["path"])).withLocations(_loc_table(lat, lon))
    it = iter(reader)
    i = 0
    while True:
        t0 = time.perf_counter()
        with t.phase("extract"):
            m = next(it, None)
            if m is None:
                break
            meta = _meta(m, i)
            r = m.getDataWithLocations()
            tbl = points_table(meta, r["surrogate_key"], r["value"], r["nearestlatitude"],
                               r["nearestlongitude"], r["distance"])
        if per_message is not None:
            per_message.append(time.perf_counter() - t0)
        if w:
            with t.phase("write"):
                w.write_table(tbl, row_group_size=max(len(tbl), 1))
        n += len(tbl)
        nm += 1
        i += 1
        if max_messages and nm >= max_messages:
            break
    if w:
        w.close()
    return dict(rows=n, messages=nm)
