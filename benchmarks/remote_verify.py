#!/usr/bin/env python3
"""Equivalence checks for remote_bench.py: do gta, herbie and herbie_gta return the same messages and the same numbers?

    ECCODES_DIR=<prefix> python benchmarks/remote_verify.py [--date 2026-12-06 --cycle 0]

Reads the tables the first (untimed) pass of remote_bench.py wrote to data/remote_out/ and checks, per scenario:

* the .idx of every file: lines matched by the regex, sub-message lines (`n.1`, `n.2`), duplicate looking lines;
* the set of messages (shortName, typeOfLevel, level, step) of every tool against `gta`: missing / extra / renamed;
* long variant: values per grid point, joined on the coordinates (longitude modulo 360, rounded to 1e-6 deg). Herbie
  (cfgrib's default) returns float32, so gribtoarrow's float64 is cast to float32 and compared bit for bit;
* `herbie_gta` must equal `gta` exactly (same bytes, same decoder);
* points variant: values of the nearest point by location id, and the nearest point itself compared with a brute-force
  search (cKDTree on unit-sphere xyz over every grid point of the same message).
Writes results/remote_verify.json.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from remote_bench import N_POINTS, OUT, SCENARIOS, make_locations, url_for  # noqa: E402

KEYS = ["shortName", "typeOfLevel", "level", "step"]


def load(tool, sc, variant):
    p = OUT / f"{tool}_{sc}_{variant}.parquet"
    return pq.read_table(p) if p.exists() else None


def keyset(t):
    return {tuple(d[k] for k in KEYS) for d in t.select(KEYS).group_by(KEYS).aggregate([]).to_pylist()}


def fmtkey(k):
    return f"{k[0]}/{k[1]}/{k[2]:g}/{k[3]}"


def check_idx(date, cycle):
    """Index lines per scenario: matched lines, sub-message lines, duplicates."""
    from gribtoarrow.index import read_index
    out = {}
    cache = {}
    for sc, d in SCENARIOS.items():
        per_file = []
        for fxx in d["fxx"]:
            url = url_for(d["model"], date, cycle, fxx)
            if url not in cache:
                cache[url] = read_index(url + ".idx")
            idx = cache[url]
            lines = idx.column("line").to_pylist()
            msgs = [str(x) for x in idx.column("message").to_pylist()]
            rx = re.compile(d["regex"])
            matched = [i for i, ln in enumerate(lines) if rx.search(ln)]
            sub = [m for m in msgs if "." in m]
            seen, dups = {}, []
            for ln in lines:
                parts = ln.split(":")
                k = tuple(parts[3:6]) if len(parts) > 5 else tuple(parts[1:])
                if k in seen:
                    dups.append((seen[k], ln))
                seen[k] = ln
            per_file.append(dict(url=url, lines_total=len(lines), matched=len(matched),
                                 matched_lines=[lines[i] for i in matched], submessage_lines_in_file=len(sub),
                                 submessage_examples=sub[:5], duplicate_lines_in_file=len(dups), duplicate_examples=dups[:3],
                                 matched_submessages=[msgs[i] for i in matched if "." in msgs[i]],
                                 matched_duplicates=[d_ for d_ in dups if rx.search(d_[1])][:5]))
        out[sc] = per_file
    return out


def coord_key(lat, lon):
    return (np.round(np.asarray(lat, np.float64), 6), np.round(np.asarray(lon, np.float64) % 360.0, 6))


def compare_long(ref, other):
    """Per message, join on rounded coordinates and compare ref (float64 -> float32) with other (float32)."""
    res = dict(messages={}, total_rows_ref=ref.num_rows, total_rows_other=other.num_rows)
    tot_mism = tot_join = 0
    for k in sorted(keyset(ref) & keyset(other)):
        m1 = pc.and_(pc.and_(pc.equal(ref["shortName"], k[0]), pc.equal(ref["typeOfLevel"], k[1])),
                     pc.and_(pc.equal(ref["level"], k[2]), pc.equal(ref["step"], k[3])))
        m2 = pc.and_(pc.and_(pc.equal(other["shortName"], k[0]), pc.equal(other["typeOfLevel"], k[1])),
                     pc.and_(pc.equal(other["level"], k[2]), pc.equal(other["step"], k[3])))
        a, b = ref.filter(m1), other.filter(m2)
        la, lo = coord_key(a["lat"].to_numpy(), a["lon"].to_numpy())
        lb, lob = coord_key(b["lat"].to_numpy(), b["lon"].to_numpy())
        va = a["value"].fill_null(np.nan).to_numpy(zero_copy_only=False).astype(np.float32)
        vb = b["value"].fill_null(np.nan).to_numpy(zero_copy_only=False).astype(np.float32)
        # same grid order is the common case; fall back to a join otherwise
        same_order = len(la) == len(lb) and np.array_equal(la, lb) and np.array_equal(lo, lob)
        if same_order:
            ia, ib = np.arange(len(la)), np.arange(len(lb))
        else:
            ka = la * 1e3 + lo * 1e-3  # not used for identity, only to sort; identity is the exact pair below
            da = {(x, y): i for i, (x, y) in enumerate(zip(la.tolist(), lo.tolist()))}
            pairs = [(da.get((x, y)), j) for j, (x, y) in enumerate(zip(lb.tolist(), lob.tolist()))]
            pairs = [(i, j) for i, j in pairs if i is not None]
            ia, ib = np.array([p[0] for p in pairs]), np.array([p[1] for p in pairs])
        x, y = va[ia], vb[ib]
        both_nan = np.isnan(x) & np.isnan(y)
        bit_equal = (x.view(np.uint32) == y.view(np.uint32)) | both_nan
        mism = int((~bit_equal).sum())
        with np.errstate(invalid="ignore"):
            maxdiff = float(np.nanmax(np.abs(x.astype(np.float64) - y))) if len(x) and not both_nan.all() else 0.0
        res["messages"][fmtkey(k)] = dict(rows_ref=len(la), rows_other=len(lb), joined=len(ia), same_order=bool(same_order),
                                          mismatches=mism, max_abs_diff=maxdiff, nan_ref=int(np.isnan(va).sum()),
                                          nan_other=int(np.isnan(vb).sum()))
        tot_mism += mism
        tot_join += len(ia)
    res.update(joined_rows=tot_join, mismatching_rows=tot_mism)
    return res


def tables_identical(a, b):
    """Exact equality of two tables (same rows in the same order, NaN == NaN, null == null)."""
    if a.schema.names != b.schema.names or a.num_rows != b.num_rows:
        return False
    for n in a.schema.names:
        x, y = a[n].combine_chunks(), b[n].combine_chunks()
        if pa.types.is_floating(x.type):
            xa, ya = x.fill_null(np.nan).to_numpy(zero_copy_only=False), y.fill_null(np.nan).to_numpy(zero_copy_only=False)
            if not np.array_equal(xa, ya, equal_nan=True):
                return False
        elif not x.equals(y):
            return False
    return True


def compare_points(ref, other, lat, lon):
    out = dict(messages={})
    for k in sorted(keyset(ref) & keyset(other)):
        def sel(t):
            m = pc.and_(pc.and_(pc.equal(t["shortName"], k[0]), pc.equal(t["typeOfLevel"], k[1])),
                        pc.and_(pc.equal(t["level"], k[2]), pc.equal(t["step"], k[3])))
            return t.filter(m)
        a, b = sel(ref), sel(other)
        da = {int(i): j for j, i in enumerate(a["loc_id"].to_pylist())}
        ids = [int(i) for i in b["loc_id"].to_pylist() if int(i) in da]
        ia = np.array([da[i] for i in ids])
        db = {int(i): j for j, i in enumerate(b["loc_id"].to_pylist())}
        ib = np.array([db[i] for i in ids])
        va = a["value"].fill_null(np.nan).to_numpy(zero_copy_only=False).astype(np.float32)[ia]
        vb = b["value"].fill_null(np.nan).to_numpy(zero_copy_only=False).astype(np.float32)[ib]
        same_val = (va.view(np.uint32) == vb.view(np.uint32)) | (np.isnan(va) & np.isnan(vb))
        nla, nlo = a["nearest_lat"].to_numpy()[ia], a["nearest_lon"].to_numpy()[ia] % 360.0
        nlb, nob = b["nearest_lat"].to_numpy()[ib], b["nearest_lon"].to_numpy()[ib] % 360.0
        same_pt = (np.abs(nla - nlb) < 1e-6) & (np.abs(((nlo - nob) + 180) % 360 - 180) < 1e-6)
        out["messages"][fmtkey(k)] = dict(locations_ref=a.num_rows, locations_other=b.num_rows, joined=len(ids),
                                          value_mismatches=int((~same_val).sum()), nearest_point_differs=int((~same_pt).sum()))
    return out


def _xyz(lat_deg, lon_deg):
    a, b = np.radians(lat_deg), np.radians(lon_deg)
    return np.column_stack([np.cos(a) * np.cos(b), np.cos(a) * np.sin(b), np.sin(a)])


def brute_force_points(long_ref, points_by_tool, lat, lon):
    """For one message of the long table (every grid point) find the nearest grid point of every location with a cKDTree on
    unit-sphere xyz and compare it with what each tool picked. A pick at the same great circle distance (1e-9 rad) as the
    brute-force point counts as a tie, not an error."""
    from scipy.spatial import cKDTree
    out = {}
    keys = sorted(keyset(long_ref))
    k = keys[0]                                              # grids are the same for all messages of a file; check one per scenario
    m = pc.and_(pc.and_(pc.equal(long_ref["shortName"], k[0]), pc.equal(long_ref["typeOfLevel"], k[1])),
                pc.and_(pc.equal(long_ref["level"], k[2]), pc.equal(long_ref["step"], k[3])))
    g = long_ref.filter(m)
    glat, glon = g["lat"].to_numpy(), g["lon"].to_numpy()
    tree = cKDTree(_xyz(glat, glon))
    q = _xyz(lat, lon)
    d, idx = tree.query(q)
    for tool, pt in points_by_tool.items():
        sel = pc.and_(pc.and_(pc.equal(pt["shortName"], k[0]), pc.equal(pt["typeOfLevel"], k[1])),
                      pc.and_(pc.equal(pt["level"], k[2]), pc.equal(pt["step"], k[3])))
        p = pt.filter(sel)
        order = np.argsort(p["loc_id"].to_numpy())
        ids = p["loc_id"].to_numpy()[order]
        nla, nlo = p["nearest_lat"].to_numpy()[order], p["nearest_lon"].to_numpy()[order]
        pick = _xyz(nla, nlo)
        dist_pick = np.linalg.norm(pick - q[ids], axis=1)
        same_pt = (np.abs(nla - glat[idx[ids]]) < 1e-6) & (np.abs(((nlo - glon[idx[ids]]) + 180) % 360 - 180) < 1e-6)
        tie = (~same_pt) & (np.abs(dist_pick - d[ids]) < 1e-9)
        wrong = (~same_pt) & ~tie
        ex = []
        for j in np.flatnonzero(wrong)[:5]:
            ex.append(dict(loc=[float(lat[ids[j]]), float(lon[ids[j]])], tool_pick=[float(nla[j]), float(nlo[j])],
                           brute=[float(glat[idx[ids[j]]]), float(glon[idx[ids[j]]])],
                           chord_ratio=float(dist_pick[j] / max(d[ids[j]], 1e-300))))
        out[tool] = dict(message=fmtkey(k), locations=int(len(ids)), agree=int(same_pt.sum()), ties=int(tie.sum()),
                         wrong=int(wrong.sum()), wrong_lon_ge_359_875=int((wrong & (np.asarray(lon)[ids] % 360 > 359.875)).sum()),
                         wrong_examples=ex)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="2026-12-06")
    ap.add_argument("--cycle", type=int, default=0)
    a = ap.parse_args()
    doc = dict(date=a.date, cycle=a.cycle, idx=check_idx(a.date, a.cycle), scenarios={})
    for sc, d in SCENARIOS.items():
        r = doc["scenarios"].setdefault(sc, {})
        lat, lon = make_locations(d["model"], N_POINTS)
        for variant in ("long", "points"):
            tabs = {t: load(t, sc, variant) for t in ("gta", "gta_w1", "herbie", "herbie_fast", "herbie_gta")}
            tabs = {t: v for t, v in tabs.items() if v is not None}
            if "gta" not in tabs:
                continue
            ref = tabs["gta"]
            rv = r.setdefault(variant, dict(tools=sorted(tabs), messages=sorted(fmtkey(k) for k in keyset(ref))))
            rk = keyset(ref)
            for t, tab in tabs.items():
                if t == "gta":
                    continue
                tk = keyset(tab)
                e = dict(missing_vs_gta=sorted(fmtkey(k) for k in rk - tk), extra_vs_gta=sorted(fmtkey(k) for k in tk - rk),
                         rows=tab.num_rows, rows_gta=ref.num_rows, value_type=str(tab["value"].type))
                if t in ("herbie_gta", "gta_w1"):
                    e["identical_to_gta"] = tables_identical(ref, tab)
                else:
                    e.update(compare_long(ref, tab) if variant == "long" else compare_points(ref, tab, lat, lon))
                rv[t] = e
            if variant == "points":
                longref = load("gta", sc, "long")
                if longref is not None:
                    rv["brute_force"] = brute_force_points(longref, {t: v for t, v in tabs.items()}, lat, lon)
    p = HERE / "results" / "remote_verify.json"
    p.write_text(json.dumps(doc, indent=1, default=str))
    # compact printout
    for sc, r in doc["scenarios"].items():
        print("==", sc, SCENARIOS[sc]["desc"])
        for variant, v in r.items():
            print(" ", variant, "tools", v["tools"], "messages", len(v["messages"]))
            for t, e in v.items():
                if t in ("tools", "messages", "brute_force"):
                    continue
                s = {k: e[k] for k in e if k in ("missing_vs_gta", "extra_vs_gta", "identical_to_gta", "joined_rows",
                                                 "mismatching_rows", "value_type")}
                if "messages" in e:
                    s["max_abs_diff"] = max([m.get("max_abs_diff", 0) for m in e["messages"].values()] or [0])
                    s["value_mismatches"] = sum(m.get("value_mismatches", m.get("mismatches", 0)) for m in e["messages"].values())
                    s["nearest_differs"] = sum(m.get("nearest_point_differs", 0) for m in e["messages"].values())
                print("   ", t, s)
            for t, b in v.get("brute_force", {}).items():
                print("    brute", t, {k: b[k] for k in b if k != "wrong_examples"})
    print("idx:")
    for sc, files in doc["idx"].items():
        print(" ", sc, [(f["matched"], f["submessage_lines_in_file"], f["duplicate_lines_in_file"], f["matched_submessages"],
                         len(f["matched_duplicates"])) for f in files])
    print("wrote", p)


if __name__ == "__main__":
    main()
