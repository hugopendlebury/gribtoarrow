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

# 6. (run 2) 0..360 location longitudes: the same place given as lon and lon+360 must give the same rows (regional grids
#    and non-regular grids), and the original passthrough lon must be kept
def _rows(path, lats, lons, take):
    out = {}
    for i, msg in enumerate(GribReader(path).withLocations(pa.table({"lat": lats, "lon": lons}))):
        if i in take:
            t = msg.getDataWithLocations()
            out[i] = dict(n=t.num_rows, lon=t["lon"].to_pylist(), nlat=[round(x, 6) for x in t["nearestlatitude"].to_pylist()],
                          nlon=[round(x, 6) for x in t["nearestlongitude"].to_pylist()], v=t["value"].to_pylist())
        if i >= max(take):
            break
    return out
chk = {}
for name, path, take, lat0, lon0 in (("multi_US25_g2_and_g1", multi, (1, 7), 40.0, -100.0), ("multi_EU25_g2_and_g1", multi, (0, 6), 51.5, -0.06),
                                      ("hrrr_lambert", str(DATA / "hrrr_f00.grib2"), (0,), 40.0, -100.0),
                                      ("gfs_global", str(DATA / "gfs_subset.grib2"), (0,), 40.0, -100.0)):
    r = _rows(path, [lat0, lat0], [lon0, lon0 + 360.0], take)
    chk[name] = {str(i): dict(rows=d["n"], passthrough_lon=d["lon"], same_nearest_point=(d["nlat"][0] == d["nlat"][-1] and
                                                                                    d["nlon"][0] % 360 == d["nlon"][-1] % 360),
                              same_value=d["v"][0] == d["v"][-1]) for i, d in r.items()}
res["lon_0_360_same_place_as_negative_lon(lon,lon+360)"] = chk

# 7. (run 2) in-domain rule on the Lambert grid: points far outside the CONUS domain produce no rows, points inside do
hr = str(DATA / "hrrr_f00.grib2")
probe_pts = [(40.0, -100.0, "inside CONUS"), (50.0, 10.0, "Europe"), (-33.9, 151.2, "Sydney"), (21.5, -122.0, "SW part of the domain"),
             (60.0, -100.0, "Canada north of domain"), (25.0, -80.0, "Florida"), (35.0, -140.0, "Pacific")]
msg0 = next(iter(GribReader(hr).withLocations(pa.table({"lat": [p[0] for p in probe_pts], "lon": [p[1] for p in probe_pts]}))))
t = msg0.getDataWithLocations()
got = {int(k): (round(d, 3)) for k, d in zip(t["surrogate_key"].to_pylist(), t["distance"].to_pylist())}
res["hrrr_in_domain_rule(location -> distance_km to nearest grid point, absent = dropped)"] = {
    f"{p[2]} ({p[0]},{p[1]})": got.get(i, "dropped") for i, p in enumerate(probe_pts)}

RESULTS.mkdir(exist_ok=True)
(RESULTS / "probe.json").write_text(json.dumps(res, indent=1, default=str))
print(json.dumps(res, indent=1, default=str))
