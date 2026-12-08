"""xarray + zarr-python 3 implementations of the Zarr benchmark scenarios.

Modes (the tool name): ``xarray`` = ``open_zarr(chunks=None)``, lazily indexed arrays read by zarr-python 3's own async
concurrency (no Dask); ``xarray_dask`` = default ``open_zarr`` (Dask arrays, threaded scheduler); ``xarray_zarrs`` = as
``xarray`` but with the ``zarrs`` Rust codec pipeline (zarrs-python).
"""
from __future__ import annotations

import datetime as dt

import numpy as np

from zbench_common import (SCENARIOS, START, FsspecCounter, long_table, parquet_writer, point_set, save_field,
                           save_points, source_url)


def run(tool, scenario, source, hours, out, t):
    import xarray as xr
    import zarr
    counter = FsspecCounter()
    if source == "net":
        counter.install()
    if tool == "xarray_zarrs":
        zarr.config.set({"codec_pipeline.path": "zarrs.ZarrsCodecPipeline"})
    sc = SCENARIOS[scenario]
    last = START + dt.timedelta(hours=hours - 1)
    url = source_url(source)
    kwargs: dict = dict(consolidated=True)
    # dask mode: chunks={} = one dask chunk per zarr chunk.  Every variable of ARCO has 1.3 million hourly chunks, and
    # open_zarr builds a Dask graph for all 277 variables: 36 s and 7 GB for one field (measured, smoke test), so the
    # dask mode drops the variables it does not need at open, which is what a careful user would do.
    kwargs["chunks"] = {} if tool == "xarray_dask" else None
    with t.phase("open"):
        if tool == "xarray_dask":
            group = zarr.open_consolidated(url)
            coords = {"time", "latitude", "longitude", "level"}
            kwargs["drop_variables"] = [k for k in group.array_keys() if k not in coords and k not in sc["variables"]]
        ds = xr.open_zarr(url, **kwargs)
    info: dict = {}
    if sc["kind"] == "field":
        with t.phase("read"):
            values = ds[sc["variables"][0]].sel(time=START).values
        save_field(out, values)
    elif sc["kind"] == "shapes":
        info = _shapes(ds, sc, hours, last, out, t)
    elif sc["kind"] == "parquet":
        info = _parquet(ds, sc, hours, last, out, t)
    else:
        lat, lon = point_set(sc["points"])
        var = ds[sc["variables"][0]]
        with t.phase("read"):
            window = var.sel(time=slice(START, last))
            picked = window.sel(latitude=xr.DataArray(lat, dims="p"), longitude=xr.DataArray(lon, dims="p"),
                                method="nearest").load()
        # dims (time, p) or (time, level, p) for these stores
        assert picked.dims[0] == "time" and picked.dims[-1] == "p", picked.dims
        save_points(out, picked.values, picked["latitude"].values, picked["longitude"].values)
    info["net"] = counter.result() if source == "net" else None
    if tool == "xarray_zarrs":
        info["codec_pipeline"] = zarr.config.get("codec_pipeline.path")
    return info


def _parquet(ds, sc, hours, last, out, t):
    names = list(sc["variables"])
    with t.phase("read"):
        loaded = ds[names].sel(time=slice(START, last)).load()
    rows = fields = 0
    writer = None
    for name in names:
        for i in range(hours):
            when = START + dt.timedelta(hours=i)
            with t.phase("write"):
                table = long_table(name, when, loaded[name].isel(time=i).values)
                if writer is None:
                    writer = parquet_writer(out, table.schema)
                writer.write_table(table, row_group_size=table.num_rows)
            rows += table.num_rows
            fields += 1
    writer.close()
    return dict(rows=rows, fields=fields)


def _shapes(ds, sc, hours, last, out, t):
    """xarray + regionmask: mask_3D on the grid (bbox .sel first for the small set), then the long rows."""
    from shapes_common import ensure_shapes, regionmask_long, write_long
    path = ensure_shapes()[sc["shapes"]]
    da = ds[sc["variables"][0]].sel(time=slice(START, last))
    table, info = regionmask_long(da, path, sc["shapes"] == "small", t, "latitude", "longitude", "time")
    with t.phase("write"):
        write_long(out, table)
    return dict(info, rows=table.num_rows)
