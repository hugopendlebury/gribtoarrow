#!/usr/bin/env python3
"""Verify the shapes benchmarks: gribtoarrow vs xarray + regionmask, from the long Parquet files both tools wrote.

    python benchmarks/verify_shapes.py --out benchmarks/results/shapes_verify.json \
        e_countries:zarr=<gta.parquet>,<xr.parquet>,countries  e_small:zarr=...  gfs_countries:grib=...

For every pair:
* membership: the (shape_id, latitude, longitude) points of each tool (time ignored: membership does not depend on it,
  checked by counting rows per point), the number of points only in gribtoarrow / only in regionmask, and for every
  differing point the planar distance in degrees to the outline of its shape (shapely, longitude shifted by 0, +-360).
  A difference is "explained" when that distance is <= 1e-6.
* values: for rows whose (shape_id, datetime, latitude, longitude) exist in both, the float64 bit patterns of ``value``
  are compared (NaN == NaN); the number of rows compared and the number that differ.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from shapes_common import LABEL, ensure_shapes  # noqa: E402


def read(path: str) -> pd.DataFrame:
    import pyarrow.parquet as pq
    cols = ["shape_id", "datetime", "latitude", "longitude", "value"]
    if "fraction" in pq.read_schema(path).names:
        cols.append("fraction")
    t = pq.read_table(path, columns=cols)
    return t.to_pandas()


def dist_to_outline(geom, lat: float, lon: float) -> float:
    from shapely.geometry import Point
    lon = ((lon + 180.0) % 360.0) - 180.0 if lon != 180.0 else 180.0
    return min(geom.boundary.distance(Point(lon + s, lat)) for s in (0.0, 360.0, -360.0))


def verify(name: str, a_path: str, b_path: str, shapes: str) -> dict:
    import geopandas as gpd
    a, b = read(a_path), read(b_path)
    gdf = gpd.read_file(ensure_shapes()[shapes])
    out: dict = dict(name=name, rows_gribtoarrow=len(a), rows_regionmask=len(b), files=dict(gribtoarrow=a_path, regionmask=b_path))
    key = ["shape_id", "latitude", "longitude"]
    pa_, pb_ = a.drop_duplicates(key)[key], b.drop_duplicates(key)[key]
    out["points_gribtoarrow"], out["points_regionmask"] = len(pa_), len(pb_)
    m = pa_.merge(pb_, on=key, how="outer", indicator=True)
    only_a, only_b = m[m["_merge"] == "left_only"], m[m["_merge"] == "right_only"]
    out["points_common"] = int((m["_merge"] == "both").sum())
    out["points_only_gribtoarrow"], out["points_only_regionmask"] = len(only_a), len(only_b)
    ntimes = a["datetime"].nunique()
    out["timestamps"] = int(ntimes)
    out["rows_per_point_uniform"] = bool((a.groupby(key).size() == ntimes).all() and (b.groupby(key).size() == ntimes).all())
    diffs = []
    for side, df in (("only_gribtoarrow", only_a), ("only_regionmask", only_b)):
        for sid, lat, lon in zip(df["shape_id"], df["latitude"], df["longitude"]):
            d = dist_to_outline(gdf.geometry.iloc[int(sid)], float(lat), float(lon))
            diffs.append(dict(side=side, shape_id=int(sid), shape=str(gdf[LABEL].iloc[int(sid)]), lat=float(lat), lon=float(lon), dist_deg=d))
    out["differing_points"] = len(diffs)
    out["differing_within_1e-6"] = sum(d["dist_deg"] <= 1e-6 for d in diffs)
    out["differing_max_dist_deg"] = max((d["dist_deg"] for d in diffs), default=0.0)
    by: dict = {}
    for d in diffs:
        k = f"{d['side']} {d['shape']} lat={d['lat']:g}"
        by[k] = by.get(k, 0) + 1
    out["differing_by_side_shape_lat"] = by
    out["differing_detail"] = sorted(diffs, key=lambda d: -d["dist_deg"])[:40]
    # a point on an outline can belong to a shape in one tool and to the neighbour in the other
    both = a.merge(b, on=["shape_id", "datetime", "latitude", "longitude"], suffixes=("_a", "_b"))
    va = both["value_a"].to_numpy(np.float64).view(np.uint64)
    vb = both["value_b"].to_numpy(np.float64).view(np.uint64)
    nan = np.isnan(both["value_a"].to_numpy()) & np.isnan(both["value_b"].to_numpy())
    out["value_rows_compared"] = len(both)
    out["value_rows_differing_bits"] = int(((va != vb) & ~nan).sum())
    out["value_nans_both"] = int(nan.sum())
    if "fraction" in a.columns:  # cells="fraction" vs regionmask mask_3D_frac_approx (subsampled, so only approximate)
        fa = a[a["datetime"] == a["datetime"].iloc[0]].set_index(key)["fraction"]
        fb = b[b["datetime"] == b["datetime"].iloc[0]].set_index(key)["fraction"]
        j = pd.concat([fa.rename("gta"), fb.rename("rm")], axis=1)
        both_ = j.dropna()
        d = (both_["gta"].astype(float) - both_["rm"].astype(float)).abs()
        only_g = j[j["rm"].isna()]["gta"]
        only_r = j[j["gta"].isna()]["rm"]
        out["fraction"] = dict(
            cells_gribtoarrow=int(fa.size), cells_regionmask=int(fb.size), cells_common=int(len(both_)),
            only_gribtoarrow=int(only_g.size), only_gribtoarrow_max_fraction=float(only_g.max()) if only_g.size else 0.0,
            only_regionmask=int(only_r.size), only_regionmask_max_fraction=float(only_r.max()) if only_r.size else 0.0,
            common_abs_diff_max=float(d.max()), common_abs_diff_mean=float(d.mean()),
            common_gt_0_02=int((d > 0.02).sum()), common_gt_0_05=int((d > 0.05).sum()),
            gribtoarrow_fraction_in_0_1=bool(((fa > 0) & (fa <= 1)).all()),
            sum_fraction_gribtoarrow=float(fa.astype(float).sum()), sum_fraction_regionmask=float(fb.astype(float).sum()))
    return out


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--out", required=True)
    p.add_argument("pairs", nargs="+", help="name=gribtoarrow.parquet,regionmask.parquet,countries|small")
    a = p.parse_args()
    results = []
    for spec in a.pairs:
        name, rest = spec.split("=", 1)
        ga, gb, shapes = rest.split(",")
        r = verify(name, ga, gb, shapes)
        results.append(r)
        print(f"{name}: rows {r['rows_gribtoarrow']} / {r['rows_regionmask']}, points {r['points_gribtoarrow']} / {r['points_regionmask']}, "
              f"differing points {r['differing_points']} (only gta {r['points_only_gribtoarrow']}, only regionmask "
              f"{r['points_only_regionmask']}), within 1e-6 deg: {r['differing_within_1e-6']}, max dist {r['differing_max_dist_deg']:.3g}, "
              f"values compared {r['value_rows_compared']} differing bits {r['value_rows_differing_bits']}", flush=True)
    Path(a.out).write_text(json.dumps(results, indent=1))


if __name__ == "__main__":
    main()
