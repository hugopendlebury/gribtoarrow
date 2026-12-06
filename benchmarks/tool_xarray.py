"""xarray + cfgrib implementations of the benchmark scenarios.

cfgrib is opened with `open_datasets` (plural, so incompatible hypercubes become separate datasets instead of an
error) and values_dtype=float64 (cfgrib defaults to float32).  indexpath="" stops cfgrib writing .idx files next to
the data.  Messages are recovered from the hypercubes through the GRIB_* attributes (NOT the variable names, which
cfgrib renames, e.g. 4lftx -> lftx4, 2t -> t2m).  The edition comes from the dataset attribute GRIB_edition and
the grid id from the cube's spatial dimension sizes.
"""
from __future__ import annotations

import logging
import warnings

import numpy as np

import cfgrib
import xarray as xr
from common import (DATASETS, Timers, haversine_km, in_grid_mask, is_filter_match, long_schema, long_table,
                    parquet_writer, points_schema, points_table)

SPATIAL = ("latitude", "longitude", "y", "x")
BACKEND = {"values_dtype": np.dtype("float64"), "indexpath": ""}
warnings.filterwarnings("ignore", category=FutureWarning)


class _LogCapture(logging.Handler):
    def __init__(self):
        super().__init__(logging.WARNING)
        self.records = []

    def emit(self, record):
        self.records.append(record.getMessage())


CFGRIB_LOG: list[str] = []


def open_all(path, **kw):
    cap = _LogCapture()
    lg = logging.getLogger("cfgrib")
    lg.addHandler(cap)
    try:
        dss = cfgrib.open_datasets(str(path), backend_kwargs=dict(BACKEND), **kw)
    finally:
        lg.removeHandler(cap)
    CFGRIB_LOG.extend(cap.records)
    return dss


def _coord(da, name, dim_idx):
    c = da.coords[name]
    if c.ndim == 0:
        return c.values[()]
    assert c.ndim == 1, (name, c.dims)
    return c.values[dim_idx[c.dims[0]]]


def _ed_grid(ds, da):
    ny, nx = (da.sizes["latitude"], da.sizes["longitude"]) if "latitude" in da.dims else (da.sizes["y"], da.sizes["x"])
    return int(ds.attrs.get("GRIB_edition", 0)), f"{nx}x{ny}"


def _meta_for(ds, da, di):
    a = da.attrs
    tol = a.get("GRIB_typeOfLevel", "unknown")
    level_name = tol if tol in da.coords else "level"
    step = _coord(da, "step", di)
    valid = _coord(da, "valid_time", di)
    ed, grid = _ed_grid(ds, da)
    return dict(msg_index=None, edition=ed, grid=grid, shortName=a["GRIB_shortName"], paramId=int(a["GRIB_paramId"]),
                typeOfLevel=tol, level=float(_coord(da, level_name, di)) if level_name in da.coords else 0.0,
                step=int(step / np.timedelta64(1, "h")), valid_time=valid.astype("datetime64[us]").astype("O"))


def iter_messages(dss):
    """Yield (meta, getter) for every 2D slice (= GRIB message) of every cube; getter() returns the slice."""
    for ds in dss:
        for name, da in ds.data_vars.items():
            other = [d for d in da.dims if d not in SPATIAL]
            for idx in np.ndindex(*[da.sizes[d] for d in other]):
                di = dict(zip(other, idx))
                yield _meta_for(ds, da, di), (lambda da=da, di=di: da.isel(di) if di else da)


def _flat(sl):
    """xarray's 'long format' of a 2D slice: to_dataframe().reset_index()."""
    df = sl.to_dataframe(name="value").reset_index()
    return df["latitude"].to_numpy(), df["longitude"].to_numpy(), df["value"].to_numpy()


def metadata(ds, t: Timers):
    with t.phase("scan"):
        dss = open_all(DATASETS[ds]["path"])
        rows = [meta for meta, _ in iter_messages(dss)]
    return rows


def decode(ds, out, t: Timers):
    pred = DATASETS[ds]["decode_pred"]
    n = nm = 0
    w = parquet_writer(out, long_schema())
    with t.phase("open"):
        dss = open_all(DATASETS[ds]["path"])
    for meta, getter in iter_messages(dss):
        with t.phase("build"):
            if not pred(*(meta[k] for k in ("shortName", "paramId", "typeOfLevel", "level", "step"))):
                continue
            lat, lon, val = _flat(getter())
            tbl = long_table(meta, lat, lon, val)
        with t.phase("write"):
            w.write_table(tbl, row_group_size=len(tbl))
        n += len(tbl)
        nm += 1
    w.close()
    return dict(rows=n, messages=nm)


def filtered(ds, out, t: Timers):
    n = nm = 0
    w = parquet_writer(out, long_schema())
    with t.phase("open"):
        # the idiomatic way to ask cfgrib for one variable: filter_by_keys (it still has to index the whole file)
        dss = open_all(DATASETS[ds]["path"], filter_by_keys=dict(DATASETS[ds]["filter_keys"]))
    for meta, getter in iter_messages(dss):
        with t.phase("build"):
            if not is_filter_match(ds, meta["shortName"], meta["typeOfLevel"], meta["level"]):
                continue
            lat, lon, val = _flat(getter())
            tbl = long_table(meta, lat, lon, val)
        with t.phase("write"):
            w.write_table(tbl, row_group_size=len(tbl))
        n += len(tbl)
        nm += 1
    w.close()
    return dict(rows=n, messages=nm)


def points(ds, lat, lon, out, t: Timers, per_message=None):
    """Nearest point for every location in every message (one cfgrib hypercube at a time).

    regular_ll: vectorised .sel(..., method="nearest") with `points` indexers; each location's longitude is shifted
                by +-360 into the cube's own longitude convention (0..360 for GFS / the US box, -13..45 for the
                EU box ...).  Only locations inside the cube's grid (common.in_grid_mask) are looked up.
    lambert:    cKDTree over the 2D lat/lon (3D unit sphere coordinates), built once per grid, then isel with
                vectorised (y, x) indexers.  All locations are assumed inside the HRRR domain.
    """
    n = nm = 0
    w = parquet_writer(out, points_schema()) if out else None
    ids = np.arange(len(lat), dtype=np.int32)
    with t.phase("setup"):
        dss = open_all(DATASETS[ds]["path"])
    trees = {}

    def xyz(a, b):
        a, b = np.radians(a), np.radians(b)
        return np.column_stack([np.cos(a) * np.cos(b), np.cos(a) * np.sin(b), np.sin(a)])

    for ds_ in dss:
        for name, da in ds_.data_vars.items():
            with t.phase("extract"):
                if "latitude" in da.dims:   # regular_ll
                    clat, clon = da["latitude"].values, da["longitude"].values
                    dx = abs(float(clon[1] - clon[0])) if clon.size > 1 else 0.0
                    mask = in_grid_mask(lat, lon, clat[0], clat[-1], clon[0], clon[-1], dx)
                    qlon = clon[0] + np.mod(lon[mask] - clon[0], 360.0)
                    sel = da.sel(latitude=xr.DataArray(lat[mask], dims="points"),
                                 longitude=xr.DataArray(qlon, dims="points"), method="nearest")
                else:                       # lambert
                    from scipy.spatial import cKDTree
                    glat, glon = da["latitude"].values, da["longitude"].values
                    key = (glat.shape, float(glat[0, 0]), float(glon[0, 0]), float(glat[-1, -1]))
                    if key not in trees:
                        trees[key] = cKDTree(xyz(glat.ravel(), glon.ravel()))
                    mask = np.ones(len(lat), dtype=bool)
                    _, flat = trees[key].query(xyz(lat, lon))
                    iy, ix = np.unravel_index(flat, glat.shape)
                    sel = da.isel(y=xr.DataArray(iy, dims="points"), x=xr.DataArray(ix, dims="points"))
                sel = sel.load()
                nlat = np.asarray(sel["latitude"].values, dtype=np.float64)
                nlon = np.asarray(sel["longitude"].values, dtype=np.float64)
                dist = haversine_km(lat[mask], lon[mask], nlat, nlon)
            other = [d for d in sel.dims if d != "points"]
            for idx in np.ndindex(*[sel.sizes[d] for d in other]):
                di = dict(zip(other, idx))
                with t.phase("extract"):
                    meta = _meta_for(ds_, da, di)
                    vals = (sel.isel(di) if di else sel).values
                    tbl = points_table(meta, ids[mask], vals, nlat, nlon, dist)
                if w:
                    with t.phase("write"):
                        w.write_table(tbl, row_group_size=max(len(tbl), 1))
                n += len(tbl)
                nm += 1
    if w:
        w.close()
    return dict(rows=n, messages=nm)
