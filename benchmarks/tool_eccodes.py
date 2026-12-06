"""eccodes-python (low level codes_* API) implementations of the benchmark scenarios.

Two point extraction variants are provided:
  points        - naive: codes_grib_find_nearest_multiple on every message (what gribtoarrow does without its cache)
  points_reuse  - search once on the first message, then re-use the indexes with codes_get_double_elements on
                  every following message that has the same grid (what gribtoarrow's cache does)
"""
from __future__ import annotations

import datetime
import time

import numpy as np
import pyarrow as pa

import eccodes as ec
from common import (DATASETS, in_grid_mask, Timers, is_filter_match, long_schema, long_table, parquet_writer, points_schema,
                    points_table)

_GRID_KEYS = ("gridType", "numberOfPoints", "latitudeOfFirstGridPointInDegrees", "longitudeOfFirstGridPointInDegrees",
              "latitudeOfLastGridPointInDegrees", "longitudeOfLastGridPointInDegrees", "iScansNegatively",
              "jScansPositively", "Ni", "Nj", "LoVInDegrees", "Latin1InDegrees", "Latin2InDegrees", "DxInMetres")


def iter_messages(path):
    """Yields (index, handle); the handle is released after each iteration."""
    with open(path, "rb") as f:
        i = 0
        while True:
            h = ec.codes_grib_new_from_file(f)
            if h is None:
                return
            try:
                yield i, h
            finally:
                ec.codes_release(h)
            i += 1


def _meta(h, i):
    vd, vt = ec.codes_get(h, "validityDate"), ec.codes_get(h, "validityTime")
    valid = datetime.datetime(vd // 10000, vd // 100 % 100, vd % 100, vt // 100, vt % 100)
    return dict(msg_index=i, edition=ec.codes_get(h, "edition"),
                grid=f"{ec.codes_get(h, 'Ni')}x{ec.codes_get(h, 'Nj')}", shortName=ec.codes_get(h, "shortName"), paramId=ec.codes_get(h, "paramId"),
                typeOfLevel=ec.codes_get(h, "typeOfLevel"), level=ec.codes_get(h, "level"),
                step=ec.codes_get(h, "step"), valid_time=valid)


def _values(h):
    """float64 values; missing values (== the message's missingValue) become null, like gribtoarrow does."""
    return _mask_missing(h, ec.codes_get_values(h))


def metadata(ds, t: Timers):
    rows = []
    with t.phase("scan"):
        for i, h in iter_messages(DATASETS[ds]["path"]):
            rows.append(_meta(h, i))
    return rows


def decode(ds, out, t: Timers):
    pred = DATASETS[ds]["decode_pred"]
    n = nm = 0
    w = parquet_writer(out, long_schema())
    for i, h in iter_messages(DATASETS[ds]["path"]):
        with t.phase("build"):
            meta = _meta(h, i)
            if not pred(*(meta[k] for k in ("shortName", "paramId", "typeOfLevel", "level", "step"))):
                continue
            lat = ec.codes_get_array(h, "latitudes")
            lon = ec.codes_get_array(h, "longitudes")
            tbl = long_table(meta, lat, lon, _values(h))
        with t.phase("write"):
            w.write_table(tbl, row_group_size=len(tbl))
        n += len(tbl)
        nm += 1
    w.close()
    return dict(rows=n, messages=nm)


def filtered(ds, out, t: Timers):
    n = nm = 0
    w = parquet_writer(out, long_schema())
    for i, h in iter_messages(DATASETS[ds]["path"]):
        with t.phase("build"):
            if not is_filter_match(ds, ec.codes_get(h, "shortName"), ec.codes_get(h, "typeOfLevel"),
                                   ec.codes_get(h, "level")):
                continue
            meta = _meta(h, i)
            lat = ec.codes_get_array(h, "latitudes")
            lon = ec.codes_get_array(h, "longitudes")
            tbl = long_table(meta, lat, lon, _values(h))
        with t.phase("write"):
            w.write_table(tbl, row_group_size=len(tbl))
        n += len(tbl)
        nm += 1
    w.close()
    return dict(rows=n, messages=nm)


def _grid_key(h):
    return tuple(ec.codes_get(h, k) if ec.codes_is_defined(h, k) else None for k in _GRID_KEYS)


def _in_grid(h, lat, lon):
    """Which locations lie inside this message's grid (rule documented in common.in_grid_mask).

    Only regular_ll grids get a bounding test; for Lambert (HRRR) every location is assumed inside, which is
    true for the locations the benchmark generates for the datasets that contain Lambert grids."""
    if ec.codes_get(h, "gridType") != "regular_ll":
        return np.ones(len(lat), dtype=bool)
    g = lambda k: ec.codes_get(h, k)  # noqa: E731
    return in_grid_mask(lat, lon, g("latitudeOfFirstGridPointInDegrees"), g("latitudeOfLastGridPointInDegrees"),
                        g("longitudeOfFirstGridPointInDegrees"), g("longitudeOfLastGridPointInDegrees"),
                        g("iDirectionIncrementInDegrees"))


def _nearest(h, lat, lon):
    lat, lon = list(lat), list(lon)  # cffi wants lists, not ndarrays (part of the real cost of this API)
    res = ec.codes_grib_find_nearest_multiple(h, False, lat, lon)
    nlat = np.fromiter((r.lat for r in res), np.float64, len(res))
    nlon = np.fromiter((r.lon for r in res), np.float64, len(res))
    dist = np.fromiter((r.distance for r in res), np.float64, len(res))
    idx = np.fromiter((r.index for r in res), np.int64, len(res))
    val = np.fromiter((r.value for r in res), np.float64, len(res))
    return nlat, nlon, dist, idx, val


def _mask_missing(h, val):
    # eccodes semantics: with a bitmap the missing points are returned as the message's missingValue (default 9999);
    # without a bitmap every value is real (a genuine 9999.0 must not become null)
    if ec.codes_is_defined(h, "bitmapPresent") and ec.codes_get(h, "bitmapPresent"):
        return pa.array(val, mask=(val == ec.codes_get(h, "missingValue")))
    return pa.array(val)


def points(ds, lat, lon, out, t: Timers, per_message=None, reuse=False, max_messages=0):
    n = nm = 0
    w = parquet_writer(out, points_schema()) if out else None
    ids = np.arange(len(lat), dtype=np.int32)
    cache = {}  # grid key -> (mask, nlat, nlon, dist, idx)
    it = iter_messages(DATASETS[ds]["path"])
    while True:
        t0 = time.perf_counter()
        with t.phase("extract"):
            nxt = next(it, None)
            if nxt is None:
                break
            i, h = nxt
            meta = _meta(h, i)
            gk = _grid_key(h) if reuse else None
            c = cache.get(gk) if reuse else None
            if c is None:
                mask = _in_grid(h, lat, lon)
                if mask.any():
                    nlat, nlon, dist, idx, val = _nearest(h, lat[mask], lon[mask])
                else:
                    nlat = nlon = dist = val = np.empty(0)
                    idx = np.empty(0, np.int64)
                if reuse:
                    cache[gk] = (mask, nlat, nlon, dist, idx.astype(np.int32))
            else:
                mask, nlat, nlon, dist, idx = c
                val = np.asarray(ec.codes_get_double_elements(h, "values", idx.tolist())) if len(idx) else np.empty(0)
            tbl = points_table(meta, ids[mask], _mask_missing(h, val), nlat, nlon, dist)
        if per_message is not None:
            per_message.append(time.perf_counter() - t0)
        if w:
            with t.phase("write"):
                w.write_table(tbl, row_group_size=max(len(tbl), 1))
        n += len(tbl)
        nm += 1
        if max_messages and nm >= max_messages:
            break
    if w:
        w.close()
    return dict(rows=n, messages=nm)


def points_reuse(ds, lat, lon, out, t, per_message=None, max_messages=0):
    return points(ds, lat, lon, out, t, per_message, reuse=True, max_messages=max_messages)
