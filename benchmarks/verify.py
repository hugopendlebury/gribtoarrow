#!/usr/bin/env python3
"""Granular equivalence checks between the Parquet outputs of the three tools.

    python benchmarks/verify.py --dataset gfs --scenario decode            # metadata | decode | filtered | points
    python benchmarks/verify.py --dataset gfs --scenario points --n 1000   # needs run.py to have produced the outputs

Message identity: gribtoarrow and eccodes-python output the file index (msg_index) so they are compared message for
message.  cfgrib has no message index, so its messages are matched on the key
(edition, grid, shortName, paramId, typeOfLevel, level, step).  If several messages of the file share a key (e.g. GFS
APCP 0-6 h and 3-6 h, or the GRIB1/GRIB2 copies are NOT duplicates, they differ in edition) cfgrib can keep only one
of them: the first candidate whose values match is "claimed", the others are reported as dropped by cfgrib.

decode/filtered:  joined on coordinates (longitudes normalised to -180..180, sorted by (lat, lon)) so a flipped or
                  re-ordered cfgrib grid still compares point for point; values compared bitwise (float64) for
                  gribtoarrow vs eccodes and for xarray (cfgrib was opened with float64); null/NaN/missing aligned.
points:           every tool's nearest grid point per (message, location) is compared against a brute force
                  nearest (cKDTree on unit-sphere xyz over THAT MESSAGE's own lat/lon arrays), classified as
                  same point / tie (equal haversine distance within 1e-9 km) / wrong; the reported distance is compared
                  with an independent haversine (R = 6371.229 km) and the value with the decoded value at the chosen
                  grid point.  The expected set of in-grid locations per message is also checked.
"""
from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import (DATASETS, OUT, RESULTS, haversine_km, in_grid_mask, make_locations, norm_lon,  # noqa: E402
                    setup_eccodes_env)

KEY = ("edition", "grid", "shortName", "paramId", "typeOfLevel", "level", "step")
EX_LIMIT = 8


def out_path(tool, ds, scenario, n=None):
    return OUT / f"{tool}_{ds}_{scenario}{'_' + str(n) if scenario == 'points' else ''}.parquet"


def key_of(row: dict):
    return tuple(row[k] for k in KEY)


class RG:
    """Row-group index of one tool's parquet: msg_index -> rg and key -> [rg]."""

    def __init__(self, path):
        self.pf = pq.ParquetFile(path)
        self.by_msg, self.by_key = {}, defaultdict(list)
        cols = ["msg_index", *KEY]
        for i in range(self.pf.num_row_groups):
            t = self.pf.read_row_group(i, columns=cols)
            if t.num_rows == 0:
                continue
            r = {c: t[c][0].as_py() for c in cols}
            if r["msg_index"] is not None:
                self.by_msg[r["msg_index"]] = i
            self.by_key[key_of(r)].append(i)

    def read(self, i):
        return self.pf.read_row_group(i)

    def relink(self, ref_keys):
        """eccodes' `level` is an integer (sigma 0.1 -> 0, 0.5-0.8 sigma layer -> 1) while cfgrib's coordinate is the
        scaled value.  An unmatched cfgrib key is re-keyed onto the single unmatched reference key that is equal
        in everything but `level`.  Returns [(reference key, cfgrib key)] for the report."""
        loose = lambda k: k[:5] + k[6:]  # noqa: E731
        ref_keys = set(ref_keys)
        free_ref = defaultdict(list)
        for k in ref_keys:
            if k not in self.by_key:
                free_ref[loose(k)].append(k)
        free_x = defaultdict(list)
        for k in list(self.by_key):
            if k not in ref_keys:
                free_x[loose(k)].append(k)
        done = []
        for lk, rk in free_ref.items():
            if len(rk) == 1 and len(free_x.get(lk, [])) == 1:
                xk = free_x[lk][0]
                self.by_key[rk[0]] = self.by_key.pop(xk)
                done.append((rk[0], xk))
        return done


def stats():
    return Counter()


def add_ex(ex, kind, item):
    ex.setdefault(kind, [])
    if len(ex[kind]) < EX_LIMIT:
        ex[kind].append(item)


# --------------------------------------------------------------------------------------------------------------
# metadata
# --------------------------------------------------------------------------------------------------------------
def verify_metadata(ds):
    g = pq.read_table(out_path("gribtoarrow", ds, "metadata")).to_pylist()
    e = pq.read_table(out_path("eccodes", ds, "metadata")).to_pylist()
    x = pq.read_table(out_path("xarray", ds, "metadata")).to_pylist()
    res = dict(scenario="metadata", dataset=ds, messages=dict(gribtoarrow=len(g), eccodes=len(e), xarray=len(x)))
    mism = [(a, b) for a, b in zip(g, e) if a != b]
    res["gribtoarrow_vs_eccodes"] = dict(compared=min(len(g), len(e)), identical=min(len(g), len(e)) - len(mism),
                                         mismatches=len(mism), examples=[m for m in mism[:EX_LIMIT]])
    gk = defaultdict(list)
    for r in g:
        gk[key_of(r)].append(r)
    xk = Counter(key_of(r) for r in x)
    dropped, ok_valid, bad_valid = [], 0, []
    xv = defaultdict(set)
    for r in x:
        xv[key_of(r)].add(r["valid_time"])
    # eccodes' integer `level` vs cfgrib's scaled level coordinate (sigma 0.1 -> 0, 0.5-0.8 sigma layer -> 1)
    loose = lambda k: k[:5] + k[6:]  # noqa: E731
    fg, fx = defaultdict(list), defaultdict(list)
    for k in gk:
        if k not in xk:
            fg[loose(k)].append(k)
    for k in xk:
        if k not in gk:
            fx[loose(k)].append(k)
    relinked = []
    for lk, ks in fg.items():
        if len(ks) == 1 and len(fx.get(lk, [])) == 1:
            kx = fx[lk][0]
            xk[ks[0]] = xk.pop(kx)
            xv[ks[0]] = xv.pop(kx)
            relinked.append(dict(eccodes_key=list(ks[0]), cfgrib_key=list(kx)))
    for k, rows in gk.items():
        if k not in xk:
            dropped += [dict(msg_index=r["msg_index"], key=list(k), why="key absent from cfgrib") for r in rows]
            continue
        if len(rows) > xk[k]:
            dropped += [dict(msg_index=r["msg_index"], key=list(k), why="ambiguous key: cfgrib keeps %d of %d"
                             % (xk[k], len(rows))) for r in rows[xk[k]:]]
    for k, rows in gk.items():
        if k in xk:
            if all(r["valid_time"] in xv[k] for r in rows[:1]):
                ok_valid += 1
            else:
                bad_valid.append(list(k))
    extra = [list(k) for k in xk if k not in gk]
    res["xarray"] = dict(keys_in_file=len(gk), matched_keys=len([k for k in gk if k in xk]), valid_time_equal_keys=ok_valid,
                         valid_time_mismatches=bad_valid[:EX_LIMIT], extra_in_cfgrib=extra[:EX_LIMIT],
                         extra_in_cfgrib_count=len(extra), relinked_level_representation=relinked,
                         dropped_messages=len(dropped), dropped=dropped)
    return res


# --------------------------------------------------------------------------------------------------------------
# decode / filtered / points sweep
# --------------------------------------------------------------------------------------------------------------
def _lonlat_sort(lat, lon):
    return np.lexsort((np.round(norm_lon(lon), 9), np.round(lat, 9)))


def compare_decode(ref, other, st, ex, label):
    """ref/other: dict lat, lon, value (np arrays; value NaN == missing). Join on coordinates."""
    if len(ref["lat"]) != len(other["lat"]):
        st[f"{label}_rows_mismatch"] += 1
        add_ex(ex, f"{label}_rows", (len(ref["lat"]), len(other["lat"])))
        return False
    same_order = (np.array_equal(ref["lat"], other["lat"]) and
                  np.allclose(norm_lon(ref["lon"]), norm_lon(other["lon"]), atol=1e-9, rtol=0))
    if same_order:
        a, b = ref, other
        st[f"{label}_messages_same_order"] += 1
    else:
        i, j = _lonlat_sort(ref["lat"], ref["lon"]), _lonlat_sort(other["lat"], other["lon"])
        a = {k: v[i] for k, v in ref.items()}
        b = {k: v[j] for k, v in other.items()}
        st[f"{label}_messages_reordered"] += 1
    dlat = np.abs(a["lat"] - b["lat"])
    dlon = np.abs(norm_lon(a["lon"]) - norm_lon(b["lon"]))
    dlon = np.minimum(dlon, 360 - dlon)
    if dlat.max() > 1e-9 or dlon.max() > 1e-9:
        st[f"{label}_coord_mismatch_messages"] += 1
        add_ex(ex, f"{label}_coords", (float(dlat.max()), float(dlon.max())))
        return False
    st[f"{label}_coords_compared"] += len(dlat)
    st[f"{label}_coords_bit_equal"] += int(((a["lat"] == b["lat"]) & (norm_lon(a["lon"]) == norm_lon(b["lon"]))).sum())
    na, nb = np.isnan(a["value"]), np.isnan(b["value"])
    st[f"{label}_missing_ref"] += int(na.sum())
    st[f"{label}_missing_mismatch"] += int((na != nb).sum())
    both = ~na & ~nb
    va, vb = a["value"][both], b["value"][both]
    exact = va.view(np.int64) == vb.view(np.int64) if len(va) else np.zeros(0, bool)
    st[f"{label}_values_compared"] += int(both.sum())
    st[f"{label}_values_bit_identical"] += int(exact.sum())
    if not exact.all():
        d = np.abs(va[~exact] - vb[~exact])
        f32 = d <= np.maximum(1e-6 * np.abs(va[~exact]), 1e-30) * 1.0
        st[f"{label}_values_within_float32_tol"] += int(f32.sum())
        st[f"{label}_values_mismatch"] += int((~f32).sum())
        if (~f32).any():
            k = np.nonzero(~exact)[0][np.nonzero(~f32)[0][0]]
            add_ex(ex, f"{label}_values", dict(ref=float(va[k]), other=float(vb[k]), n=int((~f32).sum())))
    ok = int((na != nb).sum()) == 0 and (exact.all() or f32.all())
    return bool(ok)


def table_arrays(t, cols=("lat", "lon", "value")):
    out = {}
    for c in cols:
        col = t[c].combine_chunks()
        out[c] = col.to_numpy(zero_copy_only=False).astype(np.float64) if c == "value" else col.to_numpy()
        if c == "value" and col.null_count:
            out[c] = np.asarray(col.fill_null(float("nan")).to_numpy(zero_copy_only=False), dtype=np.float64)
    return out


def verify_decode(ds, scenario):
    setup_eccodes_env()
    import eccodes as ec
    G = RG(out_path("gribtoarrow", ds, scenario))
    E = RG(out_path("eccodes", ds, scenario))
    X = RG(out_path("xarray", ds, scenario))
    st, ex = stats(), {}
    relinked = X.relink(G.by_key.keys())
    st["xarray_keys_relinked_level_representation"] = len(relinked)
    ex["xarray_relinked"] = [dict(eccodes_key=list(a), cfgrib_key=list(b)) for a, b in relinked]
    claimed, xr_fail = set(), {}
    gmeta = {}
    for m, i in sorted(G.by_msg.items()):
        gt = G.read(i)
        st["gribtoarrow_messages"] += 1
        if m not in E.by_msg:
            st["eccodes_missing_message"] += 1
            continue
        et = E.read(E.by_msg[m])
        ga, ea = table_arrays(gt), table_arrays(et)
        if gt.drop(["lat", "lon", "value"]).equals(et.drop(["lat", "lon", "value"])):
            st["gta_vs_eccodes_metadata_columns_identical_messages"] += 1
        else:
            st["gta_vs_eccodes_metadata_mismatch_messages"] += 1
        compare_decode(ga, ea, st, ex, "gta_vs_eccodes")
        k = key_of({c: gt[c][0].as_py() for c in KEY})
        gmeta[m] = k
        # xarray: first not yet claimed rg for the key whose data matches
        if k in X.by_key:
            if k in claimed:
                st["xarray_dropped_duplicate_key"] += 1
                add_ex(ex, "xarray_dropped", dict(msg_index=m, key=list(k), why="ambiguous key, cfgrib kept another message"))
                continue
            xt = X.read(X.by_key[k][0])
            xa = table_arrays(xt)
            if len(G.by_key[k]) == 1:      # unambiguous: always compare, differences are reported, not hidden
                ok = compare_decode(ea, xa, st, ex, "xarray")
                st["xarray_messages_matched" if ok else "xarray_messages_with_differences"] += 1
                claimed.add(k)
                continue
            local_st, local_ex = stats(), {}
            ok = compare_decode(ea, xa, local_st, local_ex, "xarray")
            if ok:
                claimed.add(k)
                st.update(local_st)
                st["xarray_messages_matched"] += 1
                # was the metadata (valid_time, paramId...) equal as well?
                if (xt["valid_time"][0].as_py() != gt["valid_time"][0].as_py()):
                    st["xarray_valid_time_mismatch"] += 1
            else:
                xr_fail.setdefault(k, []).append((m, local_st, local_ex))
        else:
            st["xarray_dropped_key_absent"] += 1
            add_ex(ex, "xarray_dropped", dict(msg_index=m, key=list(k), why="no such message in any cfgrib dataset"))
    for k, fl in xr_fail.items():
        if k not in claimed:
            st["xarray_mismatch_keys"] += 1
            m, ls, le = fl[0]
            add_ex(ex, "xarray_mismatch", dict(msg_index=m, key=list(k), stats=dict(ls), examples=le))
    extra = [k for k in X.by_key if k not in set(gmeta.values())]
    st["xarray_extra_keys"] = len(extra)
    for k in extra:   # messages cfgrib has but the file does not: hypercube padding?
        xa = table_arrays(X.read(X.by_key[k][0]))
        if np.isnan(xa["value"]).all():
            st["xarray_extra_all_nan_messages"] += 1
        else:
            st["xarray_extra_messages_with_data"] += 1
            add_ex(ex, "xarray_extra_with_data", list(k))
    return dict(scenario=scenario, dataset=ds, counts=dict(st), examples=ex,
                dropped_by_cfgrib=st["xarray_dropped_duplicate_key"] + st["xarray_dropped_key_absent"])


# --------------------------------------------------------------------------------------------------------------
# points
# --------------------------------------------------------------------------------------------------------------
def xyz(lat, lon):
    a, b = np.radians(lat), np.radians(lon)
    return np.column_stack([np.cos(a) * np.cos(b), np.cos(a) * np.sin(b), np.sin(a)])


def points_arrays(t):
    return dict(loc=t["loc_id"].combine_chunks().to_numpy(), nlat=t["nearest_lat"].combine_chunks().to_numpy(),
                nlon=t["nearest_lon"].combine_chunks().to_numpy(), dist=t["distance_km"].combine_chunks().to_numpy(),
                value=np.asarray(t["value"].combine_chunks().fill_null(float("nan")).to_numpy(zero_copy_only=False),
                                 dtype=np.float64))


def check_points(tool, pa_, truth, st, ex, lat, lon):
    """Compare one tool's rows for one message against the brute force truth. Returns True if all rows are fine."""
    from scipy.spatial import cKDTree  # noqa: F401
    p = tool
    exp = truth["exp_locs"]
    got = pa_["loc"]
    order = np.argsort(got)
    got_s = got[order]
    exp_set, got_set = set(exp.tolist()), set(got.tolist())
    if got_set != exp_set:
        miss, extra = sorted(exp_set - got_set), sorted(got_set - exp_set)
        st[f"{p}_locations_missing"] += len(miss)
        st[f"{p}_locations_extra"] += len(extra)
        st[f"{p}_messages_location_set_differs"] += 1
        add_ex(ex, f"{p}_location_set", dict(missing=len(miss), extra=len(extra),
                                             missing_examples=[(i, float(lat[i]), float(lon[i])) for i in miss[:3]],
                                             extra_examples=[(i, float(lat[i]), float(lon[i])) for i in extra[:3]]))
    if len(got) != len(got_set):
        st[f"{p}_duplicate_location_rows"] += len(got) - len(got_set)
    common_ids = np.array(sorted(exp_set & got_set), dtype=np.int64)
    if len(common_ids) == 0:
        return True, None
    sel = order[np.searchsorted(got_s, common_ids)]
    nlat, nlon, dist, val = pa_["nlat"][sel], pa_["nlon"][sel], pa_["dist"][sel], pa_["value"][sel]
    tr_pos = np.searchsorted(truth["exp_locs"], common_ids)
    # which grid point did the tool pick? (query the message's own tree with its reported coordinates)
    chord, ci = truth["tree"].query(xyz(nlat, norm_lon(nlon)))
    st[f"{p}_rows_compared"] += len(common_ids)
    off_grid = chord > 1e-7
    st[f"{p}_chosen_point_not_on_grid"] += int(off_grid.sum())
    ti = truth["idx"][tr_pos]
    dc = haversine_km(lat[common_ids], lon[common_ids], truth["glat"][ci], truth["glon"][ci])
    dt = truth["dist"][tr_pos]
    same = ci == ti
    tie = ~same & (np.abs(dc - dt) <= 1e-9)
    wrong = ~same & ~tie
    st[f"{p}_nearest_same_point"] += int(same.sum())
    st[f"{p}_nearest_tie"] += int(tie.sum())
    st[f"{p}_nearest_wrong"] += int(wrong.sum())
    if wrong.any():
        k = int(np.nonzero(wrong)[0][0])
        add_ex(ex, f"{p}_wrong_nearest", dict(loc=int(common_ids[k]), lat=float(lat[common_ids[k]]),
                                              lon=float(lon[common_ids[k]]), tool_pt=(float(nlat[k]), float(nlon[k])),
                                              tool_km=float(dc[k]), best_pt=(float(truth["glat"][ti[k]]), float(truth["glon"][ti[k]])),
                                              best_km=float(dt[k]), n_wrong_in_message=int(wrong.sum())))
    # reported distance vs independent haversine to the point the tool chose
    # gribtoarrow / eccodes report distances on the message's own earth radius (GRIB2 shape 6: 6371.229 km, GRIB1
    # default sphere: 6367.47 km); the xarray benchmark code uses a fixed 6371.229 km sphere.
    r_tool = 6371.229 if p == "xarray" else truth["R"]
    dd = np.abs(dist - haversine_km(lat[common_ids], lon[common_ids], truth["glat"][ci], truth["glon"][ci], r_tool))
    st[f"{p}_distance_compared"] += len(dd)
    st[f"{p}_distance_within_1e-6km"] += int((dd <= 1e-6).sum())
    st[f"{p}_distance_within_1e-3km"] += int((dd <= 1e-3).sum())
    st[f"{p}_distance_max_abs_diff_km_x1e9"] = max(st[f"{p}_distance_max_abs_diff_km_x1e9"], int(dd.max() * 1e9))
    # value at the chosen point vs decoded value there
    ref_v = truth["values"][ci]
    n1, n2 = np.isnan(ref_v), np.isnan(val)
    st[f"{p}_missing_mismatch"] += int((n1 != n2).sum())
    b = ~n1 & ~n2
    eq = ref_v[b].view(np.int64) == val[b].view(np.int64)
    st[f"{p}_values_compared"] += int(b.sum())
    st[f"{p}_values_bit_identical"] += int(eq.sum())
    st[f"{p}_values_mismatch"] += int((~eq).sum())
    if not eq.all():
        k = np.nonzero(b)[0][np.nonzero(~eq)[0][0]]
        add_ex(ex, f"{p}_value", dict(loc=int(common_ids[k]), expected=float(ref_v[k]), got=float(val[k])))
    ok = not wrong.any() and not off_grid.any() and eq.all() and (n1 == n2).all() and got_set == exp_set
    return bool(ok), (common_ids, ci)


def verify_points(ds, n, tools):
    setup_eccodes_env()
    import eccodes as ec
    from scipy.spatial import cKDTree
    lat, lon = make_locations(ds, n)
    R = {t: RG(out_path(t, ds, "points", n)) for t in tools if out_path(t, ds, "points", n).exists()}
    st, ex = stats(), {}
    trees = {}
    claimed = {t: set() for t in R}
    ncand = Counter(key_of(r) for r in pq.read_table(out_path("eccodes", ds, "metadata")).to_pylist())
    if "xarray" in R:
        relinked = R["xarray"].relink(ncand.keys())
        st["xarray_keys_relinked_level_representation"] = len(relinked)
        ex["xarray_relinked"] = [dict(eccodes_key=list(a), cfgrib_key=list(b)) for a, b in relinked]
    fails = defaultdict(list)
    chosen = {}                      # (tool, msg) -> (loc ids, grid idx) for cross-tool comparison
    gkeys = {}
    with open(DATASETS[ds]["path"], "rb") as f:
        m = 0
        while True:
            h = ec.codes_grib_new_from_file(f)
            if h is None:
                break
            g = lambda k: ec.codes_get(h, k)  # noqa: E731
            grid = f"{g('Ni')}x{g('Nj')}"
            row = dict(edition=g("edition"), grid=grid, shortName=g("shortName"), paramId=g("paramId"),
                       typeOfLevel=g("typeOfLevel"), level=float(g("level")), step=g("step"))
            k = key_of(row)
            gkeys[m] = k
            glat, glon = ec.codes_get_array(h, "latitudes"), ec.codes_get_array(h, "longitudes")
            glon = norm_lon(glon)
            vals = ec.codes_get_values(h)
            if g("bitmapPresent"):   # eccodes semantics: values are missing only where the bitmap says so
                vals = np.where(vals == g("missingValue"), np.nan, vals)
            h_id = hash((glat.tobytes(), glon.tobytes()))
            if h_id not in trees:
                trees[h_id] = cKDTree(xyz(glat, glon))
            tree = trees[h_id]
            if g("gridType") == "regular_ll":
                mask = in_grid_mask(lat, lon, g("latitudeOfFirstGridPointInDegrees"), g("latitudeOfLastGridPointInDegrees"),
                                    g("longitudeOfFirstGridPointInDegrees"), g("longitudeOfLastGridPointInDegrees"),
                                    g("iDirectionIncrementInDegrees"))
            else:
                # non-regular grids (gribtoarrow >= bacf2a4): in-domain rule = distance to the nearest grid point
                # <= 0.75 * sqrt(Dx^2 + Dy^2) (Dx, Dy in metres; Lambert / polar / mercator)
                try:
                    thr_km = 0.75 * float(np.hypot(g("DxInMetres"), g("DyInMetres"))) / 1000.0
                except Exception:  # noqa: BLE001
                    thr_km = float("inf")
                _, i_all = tree.query(xyz(lat, norm_lon(lon)))
                d_all = haversine_km(lat, lon, glat[i_all], glon[i_all], g("radius") / 1000.0)
                mask = d_all <= thr_km
                st["non_regular_locations_outside_domain"] += int((~mask).sum())
                st["non_regular_locations_within_1m_of_domain_threshold"] += int((np.abs(d_all - thr_km) < 1e-3).sum())
            exp_locs = np.nonzero(mask)[0]
            _, idx = tree.query(xyz(lat[exp_locs], norm_lon(lon[exp_locs])))
            truth = dict(R=g("radius") / 1000.0, exp_locs=exp_locs, tree=tree, idx=idx, glat=glat, glon=glon, values=vals,
                         dist=haversine_km(lat[exp_locs], lon[exp_locs], glat[idx], glon[idx]))
            ec.codes_release(h)
            st["file_messages"] += 1
            for tool, rg in R.items():
                label = tool
                if len(exp_locs) == 0:    # no location lies in this message's grid: no rows expected
                    has = (k in rg.by_key) if tool == "xarray" else (m in rg.by_msg)
                    st[f"{tool}_messages_expected_empty_{'and_not_empty' if has else 'ok'}"] += 1
                    continue
                if tool == "xarray":
                    if k not in rg.by_key:
                        st["xarray_dropped_key_absent"] += 1
                        add_ex(ex, "xarray_dropped", dict(msg_index=m, key=list(k), why="no such message in any cfgrib dataset"))
                        continue
                    if k in claimed[tool]:
                        st["xarray_dropped_duplicate_key"] += 1
                        add_ex(ex, "xarray_dropped", dict(msg_index=m, key=list(k), why="ambiguous key, cfgrib kept another message"))
                        continue
                    rgi = rg.by_key[k][0]
                else:
                    if m not in rg.by_msg:
                        st[f"{tool}_message_missing"] += 1
                        continue
                    rgi = rg.by_msg[m]
                pa_ = points_arrays(rg.read(rgi))
                lst, lex = stats(), {}
                ok, ch = check_points(label, pa_, truth, lst, lex, lat, lon)
                if tool == "xarray" and ncand[k] > 1:
                    if not ok:       # ambiguous key: maybe cfgrib kept another message of the group
                        fails[k].append((m, lst, lex))
                        continue
                if tool == "xarray":
                    claimed[tool].add(k)
                    st["xarray_messages_matched"] += 1
                st.update(lst)
                for kk, vv in lex.items():
                    for item in vv:
                        add_ex(ex, kk, dict(msg_index=m, **item) if isinstance(item, dict) else item)
                st[f"{tool}_messages_compared"] += 1
                if not ok:
                    st[f"{tool}_messages_with_problems"] += 1
                if ch is not None:
                    chosen[(tool, m)] = ch
            m += 1
    for k, fl in fails.items():
        if k not in claimed["xarray"]:
            st["xarray_mismatch_keys"] += 1
            mm, ls, le = fl[0]
            add_ex(ex, "xarray_mismatch", dict(msg_index=mm, key=list(k), stats=dict(ls), examples=le))
            # the failed attempt's stats are still informative: aggregate them
            for kk, vv in fl[0][1].items():
                st[f"{kk}_in_failed_xarray_message"] += vv
    # tool vs tool: identical chosen grid point per (message, location)?
    pairs = [("gribtoarrow", "eccodes"), ("gribtoarrow", "eccodes_reuse"), ("gribtoarrow", "xarray")]
    for a, b in pairs:
        for (t, m), (ids, ci) in list(chosen.items()):
            if t != a or (b, m) not in chosen:
                continue
            ids2, ci2 = chosen[(b, m)]
            if np.array_equal(ids, ids2):
                st[f"{a}_vs_{b}_same_chosen_point"] += int((ci == ci2).sum())
                st[f"{a}_vs_{b}_different_chosen_point"] += int((ci != ci2).sum())
            else:
                st[f"{a}_vs_{b}_messages_with_different_location_sets"] += 1
    return dict(scenario="points", dataset=ds, n=n, tools=list(R), counts=dict(st), examples=ex)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--all", action="store_true", help="verify every output that exists, for every dataset")
    ap.add_argument("--dataset", choices=list(DATASETS))
    ap.add_argument("--scenario", choices=("metadata", "decode", "filtered", "points"))
    ap.add_argument("--n", type=int, default=1000)
    ap.add_argument("--tools", default="gribtoarrow,eccodes,eccodes_reuse,xarray")
    a = ap.parse_args()
    if a.all:
        RESULTS.mkdir(exist_ok=True)
        for ds in DATASETS:
            todo = [("metadata", None), ("decode", None), ("filtered", None)] + [("points", n) for n in (10, 1000, 100000)]
            for sc, n in todo:
                if not any(out_path(t, ds, sc, n).exists() for t in ("gribtoarrow", "eccodes", "xarray")):
                    continue
                print("verifying", ds, sc, n, flush=True)
                if sc == "metadata":
                    r = verify_metadata(ds)
                elif sc == "points":
                    r = verify_points(ds, n, a.tools.split(","))
                else:
                    r = verify_decode(ds, sc)
                (RESULTS / f"verify_{ds}_{sc}{'_' + str(n) if n else ''}.json").write_text(json.dumps(r, indent=1, default=str))
        return
    if not a.dataset or not a.scenario:
        ap.error("--dataset and --scenario are required without --all")
    if a.scenario == "metadata":
        res = verify_metadata(a.dataset)
    elif a.scenario == "points":
        res = verify_points(a.dataset, a.n, a.tools.split(","))
    else:
        res = verify_decode(a.dataset, a.scenario)
    RESULTS.mkdir(exist_ok=True)
    name = f"verify_{a.dataset}_{a.scenario}{'_' + str(a.n) if a.scenario == 'points' else ''}.json"
    (RESULTS / name).write_text(json.dumps(res, indent=1, default=str))
    print(json.dumps(res, indent=1, default=str)[:6000])


if __name__ == "__main__":
    main()
