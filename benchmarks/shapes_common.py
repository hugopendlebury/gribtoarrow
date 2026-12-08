"""Shared helpers of the shapes benchmarks (Zarr: benchmarks/zarr/, GRIB: benchmarks/run_shapes_grib.py).

The shapes are the Natural Earth 110m admin-0 countries.  The file is downloaded here (not committed) into the bench
data dir ``SHAPES_BENCH_DIR`` (default: ``$ZARR_BENCH_DIR/shapes``).  Two shape sets:

* ``countries``: all 177 features;
* ``small``: Netherlands, Belgium, Luxembourg (to show partial reads and the bbox ``.sel`` of the xarray side).

Both tools write the same long table: shape_id (uint32), shape (dictionary), datetime (timestamp[us]), latitude,
longitude, value (float64), Parquet zstd level 3.  gribtoarrow runs with ``if_empty="skip"`` because regionmask returns
no row for a country without a grid point inside (the default ``"nearest"`` would add one row per such country).
"""
from __future__ import annotations

import hashlib
import json
import os
import urllib.request
from pathlib import Path

import numpy as np

NE_VERSION = "v5.1.2"
NE_NAME = "ne_110m_admin_0_countries"
NE_URL = f"https://raw.githubusercontent.com/nvkelso/natural-earth-vector/{NE_VERSION}/geojson/{NE_NAME}.geojson"
SMALL = ("Netherlands", "Belgium", "Luxembourg")
LABEL = "ADMIN"
PAD = 0.5  # degrees added around the bbox of the small set for the xarray .sel
COLUMNS = ["shape_id", "shape", "datetime", "latitude", "longitude", "value"]


def shapes_dir() -> Path:
    d = os.environ.get("SHAPES_BENCH_DIR")
    if d:
        return Path(d)
    zb = os.environ.get("ZARR_BENCH_DIR", "/private/tmp/claude-501/s/675931602094/scratchpad/zarr-bench")
    return Path(zb) / "shapes"


def ensure_shapes() -> dict[str, Path]:
    d = shapes_dir()
    d.mkdir(parents=True, exist_ok=True)
    full = d / f"{NE_NAME}.geojson"
    if not full.exists():
        with urllib.request.urlopen(NE_URL, timeout=120) as r:  # noqa: S310
            full.write_bytes(r.read())
    small = d / f"{NE_NAME}_small.geojson"
    if not small.exists():
        fc = json.loads(full.read_text())
        feats = [f for f in fc["features"] if f["properties"][LABEL] in SMALL]
        assert len(feats) == len(SMALL), [f["properties"][LABEL] for f in feats]
        small.write_text(json.dumps(dict(fc, features=feats)))
    return dict(countries=full, small=small)


def shapes_info() -> dict:
    paths = ensure_shapes()
    return dict(url=NE_URL, version=NE_VERSION,
                files={k: dict(path=str(p), bytes=p.stat().st_size, sha256=hashlib.sha256(p.read_bytes()).hexdigest())
                       for k, p in paths.items()})


def small_bbox(gdf) -> tuple[float, float, float, float]:
    """(lon_min, lon_max, lat_min, lat_max) of the small set, padded; all three countries lie at positive longitudes."""
    x0, y0, x1, y1 = gdf.total_bounds
    assert x0 > 0, "bbox helper assumes positive longitudes (0..360 and -180..180 agree)"
    return x0 - PAD, x1 + PAD, y0 - PAD, y1 + PAD


def regionmask_long(da, shapes_path, small: bool, t, lat_name: str, lon_name: str, time_name: str, frac: bool = False):
    """The xarray + regionmask side: a lazy (time, lat, lon) DataArray -> the long table (COLUMNS) as a pyarrow Table.

    Phases: shapes (read the file, build the Regions), bbox (.sel, small set only), load, mask (mask_3D), rows."""
    import geopandas as gpd
    import pyarrow as pa
    import regionmask
    with t.phase("shapes"):
        gdf = gpd.read_file(shapes_path)
        regions = regionmask.from_geopandas(gdf, names=LABEL)
    if small:
        x0, x1, y0, y1 = small_bbox(gdf)
        lat_desc = bool(da[lat_name].values[0] > da[lat_name].values[-1])
        with t.phase("bbox"):
            da = da.sel({lat_name: slice(y1, y0) if lat_desc else slice(y0, y1), lon_name: slice(x0, x1)})
    with t.phase("load"):
        da = da.load()
    with t.phase("mask"):
        mask = (regions.mask_3D_frac_approx if frac else regions.mask_3D)(da[lon_name], da[lat_name])
    with t.phase("rows"):
        vals = np.asarray(da.values)
        lats, lons = da[lat_name].values, da[lon_name].values
        times = da[time_name].values.astype("datetime64[us]")
        names = regions.names
        m = np.asarray(mask.values)
        region_ids = np.asarray(mask["region"].values)
        parts = []
        nt = len(times)
        for k, rid in enumerate(region_ids):
            ii, jj = np.nonzero(m[k] > 0) if frac else np.nonzero(m[k])
            n = ii.size
            if n == 0:
                continue
            v = vals[:, ii, jj].astype(np.float64).reshape(-1)  # (T, n)
            cols = {
                "shape_id": pa.array(np.full(nt * n, rid, dtype=np.uint32)),
                "shape": pa.DictionaryArray.from_arrays(pa.array(np.zeros(nt * n, dtype=np.int32)),
                                                        pa.array([names[int(rid)]])),
                "datetime": pa.array(np.repeat(times, n)),
                "latitude": pa.array(np.tile(lats[ii], nt)),
                "longitude": pa.array(np.tile(lons[jj], nt)),
                "value": pa.array(v, mask=np.isnan(v)),
            }
            if frac:  # placed after `shape`, float32, repeated for every timestamp (as gribtoarrow's rows)
                cols = {**{k_: cols[k_] for k_ in ("shape_id", "shape")},
                        "fraction": pa.array(np.tile(m[k][ii, jj].astype(np.float32), nt)),
                        **{k_: cols[k_] for k_ in ("datetime", "latitude", "longitude", "value")}}
            parts.append(pa.table(cols))
        table = pa.concat_tables(parts)
    return table, dict(regions=int(len(regions)), regions_with_points=len(parts), mask_bytes=int(m.nbytes))


def write_long(path: Path, table) -> None:
    import pyarrow.parquet as pq
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, str(path), compression="zstd", compression_level=3)  # as the other benchmarks
