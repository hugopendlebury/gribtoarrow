#!/usr/bin/env python3
"""Small targeted probes that back the "Issues found" / multi-grid sections of RESULTS.md.
Writes benchmarks/results/probe.json.   python benchmarks/probe.py"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import DATA, RESULTS, setup_eccodes_env  # noqa: E402

setup_eccodes_env()
import eccodes as ec  # noqa: E402
import numpy as np  # noqa: E402
import pyarrow as pa  # noqa: E402
from gribtoarrow import GribReader  # noqa: E402

res: dict = {}

# 1. tryGetKey returns "0" (str) for the integer 0 but ints for other values
m = next(iter(GribReader(str(DATA / "gfs_subset.grib2"))))
res["tryGetKey_level_of_msl_message(level==0)"] = repr(m.tryGetKey("level"))
for i, m in enumerate(GribReader(str(DATA / "gfs_subset.grib2"))):
    if i == 1:
        res["tryGetKey_level_of_isobaric_250_message"] = repr(m.tryGetKey("level"))
        break

# 2. location longitudes given as 0..360 instead of -180..180 on a regional grid (station filtering is on)
multi = str(DATA / "multi_grid_mixed.grib2")
locs = pa.table({"lat": [40.0, 40.0], "lon": [-100.0, 260.0]})   # the same place twice
rows = {}
for i, msg in enumerate(GribReader(multi).withLocations(locs)):
    if i in (1, 7):   # US25 GRIB2 (stored 230..305) and US25 GRIB1 (stored -130..-55)
        t = msg.getDataWithLocations()
        rows[f"msg{i}_edition{msg.getEditionNumber()}"] = t["surrogate_key"].to_pylist()
    if i > 7:
        break
res["us_grid_location_lon_-100_and_260(same place)_returned_surrogate_keys"] = rows

# 3. HRRR (Lambert): getDataWithLocations raises (minimal reproduction: one location, first message)
rd = GribReader(str(DATA / "hrrr_f00.grib2")).withLocations(pa.table({"lat": [40.0], "lon": [-100.0]}))
try:
    next(iter(rd)).getDataWithLocations()
    res["hrrr_getDataWithLocations"] = "ok"
except Exception as e:  # noqa: BLE001
    res["hrrr_getDataWithLocations"] = f"{type(e).__name__}: {e}"
with open(DATA / "hrrr_f00.grib2", "rb") as f:
    h = ec.codes_grib_new_from_file(f)
    res["hrrr_keys_latitudeOfLastGridPointInDegrees_defined"] = bool(ec.codes_is_defined(h, "latitudeOfLastGridPointInDegrees"))
    res["hrrr_gridType"] = ec.codes_get(h, "gridType")
    ec.codes_release(h)

# 3b. a genuine value of exactly 9999.0 (message has no bitmap): getData keeps it, getDataWithLocations makes it null
found = None
with open(multi, "rb") as f:
    i = 0
    while found is None:
        h = ec.codes_grib_new_from_file(f)
        if h is None:
            break
        if not ec.codes_get(h, "bitmapPresent"):
            v = ec.codes_get_values(h)
            hit = np.nonzero(v == 9999.0)[0]
            if len(hit):
                la, lo = ec.codes_get_array(h, "latitudes"), ec.codes_get_array(h, "longitudes")
                found = (i, int(hit[0]), float(la[hit[0]]), float(lo[hit[0]]), ec.codes_get(h, "shortName"),
                         ec.codes_get(h, "level"), ec.codes_get(h, "step"), ec.codes_get(h, "edition"))
        ec.codes_release(h)
        i += 1
if found:
    mi, gi, la, lo, sn, lev, step, ed = found
    reader = GribReader(multi).withLocations(pa.table({"lat": [la], "lon": [lo]}))
    for j, msg in enumerate(reader):
        if j == mi:
            res["value_9999_message"] = dict(msg_index=mi, shortName=sn, level=lev, step=step, edition=ed, grid_index=gi,
                                              lat=la, lon=lo, bitmapPresent=0)
            res["value_9999_getData_value"] = float(msg.getData()["Values"][gi].as_py())
            res["value_9999_getDataWithLocations_value"] = msg.getDataWithLocations()["value"][0].as_py()
            break

# 4. eccodes-python nearest for a location outside the message's grid (EU box message, location in the Pacific)
with open(multi, "rb") as f:
    h = ec.codes_grib_new_from_file(f)
    try:
        r = ec.codes_grib_find_nearest(h, -60.0, 100.0)[0]
        res["eccodes_nearest_outside_grid(EU25 g2, -60N 100E)"] = dict(lat=r.lat, lon=r.lon, distance_km=r.distance)
    except Exception as e:
        res["eccodes_nearest_outside_grid(EU25 g2, -60N 100E)"] = f"raises {type(e).__name__}: {e}"
    ec.codes_release(h)
    # GRIB1 with negative longitudes (US25 g1 is message 7)
    for _ in range(6):
        h = ec.codes_grib_new_from_file(f)
        ec.codes_release(h)
    h = ec.codes_grib_new_from_file(f)
    r = ec.codes_grib_find_nearest(h, 40.0, -100.0)[0]
    res["eccodes_nearest_US25_g1_negative_lon(40N,-100E)"] = dict(lat=r.lat, lon=r.lon, distance_km=r.distance,
                                                                   edition=ec.codes_get(h, "edition"))
    ec.codes_release(h)

# 5. nearest-index cache across editions: GRIB1 and GRIB2 crops of the same area must not share (edition in key),
#    messages of the same grid + edition must
reader = GribReader(multi).withLocations(pa.table({"lat": [51.5, 40.0], "lon": [-0.1, -100.0]}))
ids = {}
for i, msg in enumerate(reader):
    if i >= 240:
        break
    key, _ = msg._core.getLocationValues()
    ids.setdefault((msg.getEditionNumber(), msg.tryGetKey("Ni"), msg.tryGetKey("Nj")), set()).add(key)
res["cache_ids_per_(edition,Ni,Nj)_over_first_240_messages"] = {str(k): sorted(v) for k, v in ids.items()}

RESULTS.mkdir(exist_ok=True)
(RESULTS / "probe.json").write_text(json.dumps(res, indent=1, default=str))
print(json.dumps(res, indent=1, default=str))
