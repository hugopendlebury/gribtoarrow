#!/usr/bin/env python3
"""Build the derived multi-grid / mixed-edition benchmark files from the downloaded GFS and HRRR data.

Run after fetch_data.py.  Uses eccodes-python only (codes_clone + geometry keys + codes_set_values), so it needs the
same ECCODES_DIR as the benchmarks.  Everything is deterministic; sha256 sums go into data/manifest.json.

Regions are cropped from the GFS 0.25 deg messages (1440 x 721, lon 0..359.75, lat 90..-90, stored 0..360):
  EU   72N..30N, 13W..45E   crosses the 360/0 seam in GFS storage, so columns 1388..1439 and 0..180 are joined
  US   55N..10N, 130W..55W  stored as 230..305
and written as
  EU25  0.25 deg GRIB2 (lon first 347 .. last 45)           all 154 messages
  US25  0.25 deg GRIB2 (lon first 230 .. last 305)          all 154 messages
  EU50  0.5 deg GRIB2 (every 2nd point of EU25)             all 154 messages
  EU25  0.25 deg GRIB1 (lon first -13 .. last 45)           convertible parameters only
  US25  0.25 deg GRIB1 (lon first -130 .. last -55)         convertible parameters only (negative longitudes)
Per source message they are interleaved in that order into multi_grid_mixed.grib2 (the .grib2 name is historical:
it holds GRIB1 and GRIB2 messages).  mixed_types.grib interleaves EU25 GRIB2 crops with HRRR Lambert messages.
"""
from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import DATA, DATASETS, setup_eccodes_env  # noqa: E402

setup_eccodes_env()
import eccodes as ec  # noqa: E402

NI, NJ = 1440, 721
BOXES = {
    "EU": dict(lat_top=72.0, lat_bot=30.0, lon_w=-13.0, lon_e=45.0),
    "US": dict(lat_top=55.0, lat_bot=10.0, lon_w=-130.0, lon_e=-55.0),
}
# GRIB1 can only carry parameters with a GRIB1 equivalent: isobaric t/u/v/gh, 2 m temperature, mean sea level pressure
GRIB1_OK = lambda sn, tol: (tol == "isobaricInhPa" and sn in ("t", "u", "v", "gh")) or sn in ("2t", "prmsl")  # noqa: E731


def box_index(box):
    rows = np.arange(round((90 - box["lat_top"]) / 0.25), round((90 - box["lat_bot"]) / 0.25) + 1)
    c0 = round((box["lon_w"] % 360) / 0.25)
    c1 = round((box["lon_e"] % 360) / 0.25)
    cols = np.arange(c0, c1 + 1) if c0 <= c1 else np.concatenate([np.arange(c0, NI), np.arange(0, c1 + 1)])
    return rows, cols


def crop_message(src, rows, cols, step, lon_first, lon_last, packing="grid_simple", bits=16):
    """Clone `src` (a GFS message handle) and return a handle holding rows[::step] x cols[::step]."""
    vals = ec.codes_get_values(src).reshape(NJ, NI)
    rows, cols = rows[::step], cols[::step]
    sub = vals[np.ix_(rows, cols)]
    h = ec.codes_clone(src)
    ec.codes_set(h, "packingType", packing)
    ec.codes_set(h, "bitsPerValue", bits)
    ec.codes_set(h, "Ni", len(cols))
    ec.codes_set(h, "Nj", len(rows))
    ec.codes_set(h, "latitudeOfFirstGridPointInDegrees", float(90 - 0.25 * rows[0]))
    ec.codes_set(h, "latitudeOfLastGridPointInDegrees", float(90 - 0.25 * rows[-1]))
    ec.codes_set(h, "longitudeOfFirstGridPointInDegrees", float(lon_first))
    ec.codes_set(h, "longitudeOfLastGridPointInDegrees", float(lon_last))
    ec.codes_set(h, "iDirectionIncrementInDegrees", 0.25 * step)
    ec.codes_set(h, "jDirectionIncrementInDegrees", 0.25 * step)
    ec.codes_set_values(h, sub.ravel())
    return h, sub


def to_grib1(h2, lon_first, lon_last):
    h1 = ec.codes_clone(h2)
    ec.codes_set(h1, "edition", 1)
    ec.codes_set(h1, "longitudeOfFirstGridPointInDegrees", float(lon_first))
    ec.codes_set(h1, "longitudeOfLastGridPointInDegrees", float(lon_last))
    return h1


def msg_bytes(h) -> bytes:
    return ec.codes_get_message(h)


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    src_path = DATASETS["gfs"]["path"]
    rows_eu, cols_eu = box_index(BOXES["EU"])
    rows_us, cols_us = box_index(BOXES["US"])
    stats = dict(grib1_converted=0, grib1_failed=[], max_abs_diff_grib1_vs_grib2=0.0,
                 max_abs_diff_crop_vs_source=0.0, messages={})
    out = []
    counts = dict(EU25_g2=0, US25_g2=0, EU50_g2=0, EU25_g1=0, US25_g1=0)
    eu_g2_bytes = []   # for mixed_types.grib
    with open(src_path, "rb") as f:
        while True:
            src = ec.codes_grib_new_from_file(f)
            if src is None:
                break
            sn, tol = ec.codes_get(src, "shortName"), ec.codes_get(src, "typeOfLevel")
            vals = ec.codes_get_values(src).reshape(NJ, NI)
            made = []
            eu, sub_eu = crop_message(src, rows_eu, cols_eu, 1, 347.0, 45.0)
            us, sub_us = crop_message(src, rows_us, cols_us, 1, 230.0, 305.0)
            eu50, _ = crop_message(src, rows_eu, cols_eu, 2, 347.0, 45.0)
            made += [("EU25_g2", eu), ("US25_g2", us), ("EU50_g2", eu50)]
            for name, h, sub in (("EU25", eu, sub_eu), ("US25", us, sub_us)):
                d = float(np.max(np.abs(ec.codes_get_values(h).reshape(sub.shape) - sub)))
                stats["max_abs_diff_crop_vs_source"] = max(stats["max_abs_diff_crop_vs_source"], d)
            for name, h2, lf, ll in (("EU25", eu, -13.0, 45.0), ("US25", us, -130.0, -55.0)):
                if not GRIB1_OK(sn, tol):
                    continue
                try:
                    h1 = to_grib1(h2, lf, ll)
                    d = float(np.max(np.abs(ec.codes_get_values(h1) - ec.codes_get_values(h2))))
                    stats["max_abs_diff_grib1_vs_grib2"] = max(stats["max_abs_diff_grib1_vs_grib2"], d)
                    stats["grib1_converted"] += 1
                    made.append((f"{name}_g1", h1))
                except Exception as e:  # logged, skipped
                    stats["grib1_failed"].append(f"{sn}/{tol}/{name}: {e}")
            # interleave in the order EU25_g2, US25_g2, EU50_g2, EU25_g1, US25_g1
            for name, h in made:
                out.append(msg_bytes(h))
                counts[name] += 1
                if name == "EU25_g2":
                    eu_g2_bytes.append((sn, tol, msg_bytes(h)))
                ec.codes_release(h)
            ec.codes_release(src)
    p = DATA / "multi_grid_mixed.grib2"
    p.write_bytes(b"".join(out))
    manifest_path = DATA / "manifest.json"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
    manifest["multi_grid_mixed.grib2"] = dict(
        derived_from="gfs_subset.grib2 (regional crops, see make_derived.py)", messages=len(out), counts=counts,
        bytes=p.stat().st_size, sha256=sha256(p), **{k: v for k, v in stats.items() if k != "messages"})

    # mixed_types.grib: EU25 GRIB2 crops (isobaric t/u/v/gh + 2t, step <= 6) interleaved with HRRR messages
    hr = []
    with open(DATASETS["hrrr"]["path"], "rb") as f:
        while True:
            h = ec.codes_grib_new_from_file(f)
            if h is None:
                break
            sn, tol = ec.codes_get(h, "shortName"), ec.codes_get(h, "typeOfLevel")
            if (tol == "isobaricInhPa" and sn in ("t", "u", "v", "gh")) or (tol == "heightAboveGround" and sn in ("2t", "10u", "10v")):
                hr.append(msg_bytes(h))
            ec.codes_release(h)
    gf = [b for sn, tol, b in eu_g2_bytes if (tol == "isobaricInhPa" and sn in ("t", "u", "v", "gh")) or sn == "2t"][:len(hr)]
    mixed = []
    for i in range(max(len(hr), len(gf))):
        if i < len(gf):
            mixed.append(gf[i])
        if i < len(hr):
            mixed.append(hr[i])
    p2 = DATA / "mixed_types.grib"
    p2.write_bytes(b"".join(mixed))
    manifest["mixed_types.grib"] = dict(derived_from="multi_grid_mixed (EU25 g2) + hrrr_f00.grib2", messages=len(mixed),
                                        bytes=p2.stat().st_size, sha256=sha256(p2))
    manifest_path.write_text(json.dumps(manifest, indent=1))
    print(json.dumps({k: v for k, v in manifest["multi_grid_mixed.grib2"].items()}, indent=1))
    print("mixed_types:", manifest["mixed_types.grib"])


if __name__ == "__main__":
    main()
