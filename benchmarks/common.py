"""Shared helpers for the benchmark suite (dataset configs, timers, long-format schema, locations)."""
from __future__ import annotations

import os
import time
from contextlib import contextmanager
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
OUT = DATA / "out"          # per-run outputs (parquet) consumed by verify.py; git ignored
RESULTS = ROOT / "results"

EARTH_RADIUS_KM = 6371.229   # radius eccodes uses for find_nearest distances (verified by verify.py)


def setup_eccodes_env() -> None:
    """Point eccodes-python (and therefore cfgrib) at the same libeccodes gribtoarrow was built against.

    eccodes-python >= 2.37 would otherwise load the bundled `eccodeslib` wheel / whatever findlibs finds first.
    ECCODES_PYTHON_USE_FINDLIBS=1 + ECCODES_DIR=<prefix> makes findlibs use <prefix>/lib/libeccodes.*
    This must run before `import eccodes` / `import cfgrib`.
    """
    os.environ.setdefault("ECCODES_PYTHON_USE_FINDLIBS", "1")
    if "ECCODES_DIR" not in os.environ:
        print("WARNING: ECCODES_DIR not set; eccodes-python/cfgrib will use whatever libeccodes it finds, "
              "which may differ from the one gribtoarrow links", flush=True)


def loaded_eccodes_libs() -> list[str]:
    import subprocess
    import sys
    if sys.platform.startswith("linux"):
        with open("/proc/self/maps") as f:
            return sorted({line.split()[-1] for line in f if "libeccodes" in line})
    out = subprocess.run(["lsof", "-p", str(os.getpid())], capture_output=True, text=True).stdout  # macOS
    return sorted({line.split()[-1] for line in out.splitlines() if "libeccodes" in line})


# --------------------------------------------------------------------------------------------------------------
# message identity and datasets
# --------------------------------------------------------------------------------------------------------------
KEY_FIELDS = ("shortName", "paramId", "typeOfLevel", "level", "step")  # + edition, grid in verify


def decode_pred_gfs(shortName, paramId, typeOfLevel, level, step) -> bool:
    return step <= 3


def decode_pred_hrrr(shortName, paramId, typeOfLevel, level, step) -> bool:
    return (typeOfLevel == "isobaricInhPa" and shortName in ("t", "u", "v", "gh")) or (
        typeOfLevel == "heightAboveGround" and shortName in ("2t", "10u", "10v"))


DATASETS = {
    "gfs": dict(
        path=DATA / "gfs_subset.grib2", grid="regular_ll",
        decode_pred=decode_pred_gfs, decode_desc="all messages with step <= 3 h",
        filter_keys=dict(shortName="2t", typeOfLevel="heightAboveGround", level=2),
        filter_desc="2 m temperature, all steps",
    ),
    "hrrr": dict(
        path=DATA / "hrrr_f00.grib2", grid="lambert",
        decode_pred=decode_pred_hrrr, decode_desc="isobaric t/u/v/gh + 2t/10u/10v",
        filter_keys=dict(shortName="2t", typeOfLevel="heightAboveGround", level=2),
        filter_desc="2 m temperature (only 1 step in the file)",
    ),
}


def decode_pred_all(*a) -> bool:
    return True


DATASETS["multi"] = dict(
    path=DATA / "multi_grid_mixed.grib2", grid="multi", decode_pred=decode_pred_all,
    decode_desc="all messages",
    filter_keys=dict(shortName="2t", typeOfLevel="heightAboveGround", level=2),
    filter_desc="2 m temperature, all steps, all grids/editions")
DATASETS["mixed"] = dict(
    path=DATA / "mixed_types.grib", grid="mixed", decode_pred=decode_pred_all, decode_desc="all messages",
    filter_keys=dict(shortName="2t", typeOfLevel="heightAboveGround", level=2),
    filter_desc="2 m temperature (GFS crop and HRRR)")


def in_grid_mask(lat, lon, lat_first, lat_last, lon_first, lon_last, dx):
    """Membership rule for a regular lat/lon grid; the same rule gribtoarrow applies (station filtering).

    latitude inside [min(lat_first, lat_last), max(...)] (inclusive); longitude (normalised to -180..180) inside
    the interval from lon_first to lon_last going east (mod 360, inclusive).  A grid is global when the
    first-to-last span (+ one increment) covers 359.999 degrees, then any longitude is inside."""
    lat, lon = np.asarray(lat, np.float64), norm_lon(lon)
    lo, hi = norm_lon(lon_first), norm_lon(lon_last)
    span = (lon_last - lon_first) % 360.0
    m = (lat >= min(lat_first, lat_last)) & (lat <= max(lat_first, lat_last))
    if span >= 359.0 or span + dx >= 359.999:
        return m
    inside = (lon >= lo) & (lon <= hi) if lo <= hi else (lon >= lo) | (lon <= hi)
    return m & inside


def is_filter_match(ds: str, shortName, typeOfLevel, level) -> bool:
    f = DATASETS[ds]["filter_keys"]
    return shortName == f["shortName"] and typeOfLevel == f["typeOfLevel"] and level == f["level"]


# --------------------------------------------------------------------------------------------------------------
# timers
# --------------------------------------------------------------------------------------------------------------
class Timers:
    """Accumulates wall time per named phase; `with t.phase('decode'): ...` may be entered many times."""

    def __init__(self):
        self.wall: dict[str, float] = {}
        self.cpu: dict[str, float] = {}

    @contextmanager
    def phase(self, name: str):
        w, c = time.perf_counter(), time.process_time()
        try:
            yield
        finally:
            self.wall[name] = self.wall.get(name, 0.0) + time.perf_counter() - w
            self.cpu[name] = self.cpu.get(name, 0.0) + time.process_time() - c


# --------------------------------------------------------------------------------------------------------------
# long-format tables (shared by all tools so the Parquet schema is identical)
# --------------------------------------------------------------------------------------------------------------
def long_schema():
    import pyarrow as pa
    return pa.schema([
        ("msg_index", pa.int32()), ("shortName", pa.string()), ("paramId", pa.int32()),
        ("typeOfLevel", pa.string()), ("level", pa.float64()), ("step", pa.int32()),
        ("edition", pa.int32()), ("grid", pa.string()),
        ("valid_time", pa.timestamp("us")),
        ("lat", pa.float64()), ("lon", pa.float64()), ("value", pa.float64()),
    ])


def points_schema():
    import pyarrow as pa
    return pa.schema([
        ("msg_index", pa.int32()), ("shortName", pa.string()), ("paramId", pa.int32()),
        ("typeOfLevel", pa.string()), ("level", pa.float64()), ("step", pa.int32()),
        ("edition", pa.int32()), ("grid", pa.string()),
        ("loc_id", pa.int32()), ("value", pa.float64()),
        ("nearest_lat", pa.float64()), ("nearest_lon", pa.float64()), ("distance_km", pa.float64()),
    ])


def _consts(meta: dict, n: int):
    import pyarrow as pa
    mi = meta.get("msg_index")
    return {
        "msg_index": pa.repeat(pa.scalar(mi, pa.int32()), n),   # null when the tool cannot know the file index
        "shortName": pa.repeat(pa.scalar(meta["shortName"], pa.string()), n),
        "paramId": pa.repeat(pa.scalar(int(meta["paramId"]), pa.int32()), n),
        "typeOfLevel": pa.repeat(pa.scalar(meta["typeOfLevel"], pa.string()), n),
        "level": pa.repeat(pa.scalar(float(meta["level"]), pa.float64()), n),
        "step": pa.repeat(pa.scalar(int(meta["step"]), pa.int32()), n),
        "edition": pa.repeat(pa.scalar(int(meta["edition"]), pa.int32()), n),
        "grid": pa.repeat(pa.scalar(meta["grid"], pa.string()), n),
    }


def long_table(meta: dict, lat, lon, value):
    """meta: msg_index (or None), shortName, paramId, typeOfLevel, level, step, valid_time (datetime)."""
    import pyarrow as pa
    lat, lon, value = (pa.array(x) if not isinstance(x, (pa.Array, pa.ChunkedArray)) else x
                       for x in (lat, lon, value))
    n = len(lat)
    c = _consts(meta, n)
    vt = pa.repeat(pa.scalar(meta["valid_time"], pa.timestamp("us")), n)
    return pa.table({**{k: c[k] for k in ("msg_index", "shortName", "paramId", "typeOfLevel", "level", "step", "edition", "grid")},
                     "valid_time": vt, "lat": lat, "lon": lon, "value": value}, schema=long_schema())


def points_table(meta: dict, loc_id, value, nlat, nlon, dist):
    import pyarrow as pa
    cols = [x if isinstance(x, (pa.Array, pa.ChunkedArray)) else pa.array(x) for x in (loc_id, value, nlat, nlon, dist)]
    n = len(cols[0])
    c = _consts(meta, n)
    return pa.table({**c, "loc_id": cols[0].cast(pa.int32()), "value": cols[1], "nearest_lat": cols[2],
                     "nearest_lon": cols[3], "distance_km": cols[4]}, schema=points_schema())


def parquet_writer(path: Path, schema):
    import pyarrow.parquet as pq
    path.parent.mkdir(parents=True, exist_ok=True)
    # identical settings for every tool
    return pq.ParquetWriter(str(path), schema, compression="zstd", compression_level=3)


# --------------------------------------------------------------------------------------------------------------
# locations
# --------------------------------------------------------------------------------------------------------------
# first entries are the "interesting" ones so that even N=10 contains antimeridian / pole / seam cases
GFS_SPECIAL = [
    (0.05, 179.93), (-12.3, -179.96), (90.0, 0.0), (-33.9, -0.11), (-90.0, 100.0),
    (35.5, 180.0), (-35.5, -180.0), (89.93, 41.7), (-89.93, -122.2), (51.5, -0.06),
    (0.0, 359.9), (25.0, -179.99),
]


def haversine_km(lat1, lon1, lat2, lon2, radius=EARTH_RADIUS_KM):
    lat1, lon1, lat2, lon2 = (np.radians(np.asarray(x, dtype=np.float64)) for x in (lat1, lon1, lat2, lon2))
    a = np.sin((lat2 - lat1) / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin((lon2 - lon1) / 2) ** 2
    return 2 * radius * np.arcsin(np.sqrt(np.clip(a, 0, 1)))


def norm_lon(lon):
    """Normalise to [-180, 180)."""
    return (np.asarray(lon, dtype=np.float64) + 180.0) % 360.0 - 180.0


def hrrr_grid():
    """lat/lon (degrees, lon -180..180) of the HRRR grid in message order, cached as .npz."""
    p = DATA / "grid_hrrr.npz"
    if not p.exists():
        setup_eccodes_env()
        import eccodes as ec
        with open(DATASETS["hrrr"]["path"], "rb") as f:
            h = ec.codes_grib_new_from_file(f)
            lat = ec.codes_get_array(h, "latitudes")
            lon = ec.codes_get_array(h, "longitudes")
            ni, nj = ec.codes_get(h, "Ni"), ec.codes_get(h, "Nj")
            ec.codes_release(h)
        np.savez(p, lat=lat, lon=norm_lon(lon), ni=ni, nj=nj)
    z = np.load(p)
    return z["lat"], z["lon"], int(z["ni"]), int(z["nj"])


def make_locations(ds: str, n: int, seed: int = 12345):
    """Deterministic locations (lat, lon float64 arrays, lon in -180..180)."""
    rng = np.random.default_rng(seed)
    if ds == "gfs":
        ns = min(len(GFS_SPECIAL), n // 2)
        spec = np.array(GFS_SPECIAL[:ns], dtype=np.float64).reshape(-1, 2)
        m = n - ns
        lat = rng.uniform(-90, 90, m)
        lon = rng.uniform(-180, 180, m)
        return np.concatenate([spec[:, 0], lat]), np.concatenate([spec[:, 1], lon])
    if ds in ("multi", "mixed"):
        return _locations_multi(ds, n, rng)
    lat, lon, ni, nj = hrrr_grid()
    iy = rng.integers(5, nj - 5, n)
    ix = rng.integers(5, ni - 5, n)
    idx = iy * ni + ix                          # grid is stored row-major (i fastest)
    return lat[idx] + rng.uniform(-0.02, 0.02, n), lon[idx] + rng.uniform(-0.02, 0.02, n)


# edge cases for the multi-grid files: exactly on the EU box (72N..30N, 13W..45E) / US box (55N..10N, 130W..55W)
# edges, just outside them, and across the 0 meridian seam
MULTI_SPECIAL = [
    (72.0, 10.0), (30.0, 10.0), (50.0, -13.0), (50.0, 45.0), (72.0, -13.0), (30.0, 45.0),      # EU edges/corners
    (72.01, 10.0), (29.99, 10.0), (50.0, -13.01), (50.0, 45.01),                                  # just outside EU
    (55.0, -100.0), (10.0, -100.0), (40.0, -130.0), (40.0, -55.0), (55.0, -130.0), (10.0, -55.0),  # US edges
    (55.01, -100.0), (9.99, -100.0), (40.0, -130.01), (40.0, -54.99),                             # just outside US
    (51.5, -0.06), (51.5, 0.0), (51.5, 359.95 - 360.0), (53.48, 2.24),                            # UK / seam
    (0.0, 0.0), (-33.9, 151.2),                                                                   # neither
]


def _locations_multi(ds, n, rng):
    if ds == "mixed":      # inside the HRRR domain and the US box, outside the EU box
        return rng.uniform(25, 45, n), rng.uniform(-120, -70, n)
    ns = min(len(MULTI_SPECIAL), n // 2)
    spec = np.array(MULTI_SPECIAL[:ns], np.float64).reshape(-1, 2)
    m = n - ns
    kind = rng.integers(0, 10, m)            # 0-3 UK box, 4-7 US box, 8-9 anywhere (mostly neither)
    lat = np.where(kind < 4, rng.uniform(30, 72, m), np.where(kind < 8, rng.uniform(10, 55, m), rng.uniform(-90, 90, m)))
    lon = np.where(kind < 4, rng.uniform(-13, 45, m), np.where(kind < 8, rng.uniform(-130, -55, m),
                                                               rng.uniform(-180, 180, m)))
    return np.concatenate([spec[:, 0], lat]), np.concatenate([spec[:, 1], lon])
