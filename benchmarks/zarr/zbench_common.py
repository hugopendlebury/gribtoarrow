"""Shared definitions of the Zarr benchmark: store, scenarios, point sets, canonical outputs, request counters.

Every tool implements the same scenarios and writes the same *canonical output* (an ``.npz`` for (a), (c), (d); a
Parquet file with one row group per (variable, hour) for (b)) so that ``verify_zarr.py`` can compare them bit for bit.
"""
from __future__ import annotations

import datetime as dt
import os
import sys
import zlib
from pathlib import Path
from typing import Any

import numpy as np

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))  # benchmarks/common.py (Timers)

SCRATCH = Path(os.environ.get("ZARR_BENCH_DIR", "/private/tmp/claude-501/s/675931602094/scratchpad/zarr-bench"))
OUT = SCRATCH / "out"
LOCAL_COPY = SCRATCH / "arco_local"          # Zarr v2 directory layout, a subset of the ARCO store
RESULTS = HERE.parent / "results"

ARCO_URL = "https://storage.googleapis.com/gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3"
EPOCH = dt.datetime(1900, 1, 1)               # the store's time unit is "hours since 1900-01-01 00:00:00"
START = dt.datetime(2020, 1, 1)               # all scenarios start here (hourly)

TOOLS = ("gribtoarrow", "gribtoarrow_lowmem", "gribtoarrow_map", "gribtoarrow_parquet", "xarray", "xarray_dask", "xarray_zarrs", "tensorstore")
MODULES = {"gribtoarrow": "ztool_gribtoarrow", "gribtoarrow_lowmem": "ztool_gribtoarrow", "gribtoarrow_map": "ztool_gribtoarrow", "gribtoarrow_parquet": "ztool_gribtoarrow", "xarray": "ztool_xarray",
           "xarray_dask": "ztool_xarray", "xarray_zarrs": "ztool_xarray", "tensorstore": "ztool_tensorstore"}

SINGLE_LEVEL_VARS = ("2m_temperature", "10m_u_component_of_wind", "10m_v_component_of_wind")

#: scenario name -> (kind, variables, point set or None)
SCENARIOS: dict[str, dict[str, Any]] = {
    "a_field": dict(kind="field", variables=("2m_temperature",), points=None, default_hours=1),
    "b_parquet": dict(kind="parquet", variables=SINGLE_LEVEL_VARS, points=None, default_hours=24),
    "c_scattered": dict(kind="points", variables=("2m_temperature",), points="scattered1000", default_hours=168),
    "c_clustered": dict(kind="points", variables=("2m_temperature",), points="clustered1000", default_hours=168),
    "d_clustered": dict(kind="points", variables=("temperature",), points="clustered10", default_hours=6),
    "d_scattered": dict(kind="points", variables=("temperature",), points="scattered10", default_hours=6),
    # long rows (shape_id, shape, datetime, latitude, longitude, value) of the grid points inside Natural Earth countries
    "e_countries": dict(kind="shapes", variables=("2m_temperature",), points=None, shapes="countries", default_hours=24),
    "e_small": dict(kind="shapes", variables=("2m_temperature",), points=None, shapes="small", default_hours=24),
}


def hour_index(when: dt.datetime) -> int:
    return int((when - EPOCH).total_seconds() // 3600)


def point_set(name: str) -> tuple[np.ndarray, np.ndarray]:
    """Latitudes and longitudes (0..360, float64, not rounded so that no point sits exactly between two cells).

    Longitudes stay below 359.8 so that the nearest cell never wraps across the 0/360 seam (tools differ there)."""
    if name.startswith("scattered"):
        n = int(name[len("scattered"):])
        rng = np.random.default_rng(0 if n == 1000 else 3)
        return rng.uniform(-89.9, 89.9, n), rng.uniform(0.0, 359.7, n)
    n = int(name[len("clustered"):])
    rng = np.random.default_rng(1 if n == 1000 else 2)
    # a 5 x 5 degree box over the UK / Ireland (50..55 N, 5 W..0.3 W)
    return rng.uniform(50.0, 55.0, n), rng.uniform(355.0, 359.7, n)


def nearest_cell(lat: np.ndarray, lon: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Index of the nearest cell of the 0.25 degree grid (latitude 90 -> -90, longitude 0 -> 359.75)."""
    return np.rint((90.0 - lat) / 0.25).astype(np.int64), np.rint(lon / 0.25).astype(np.int64)


def grid_lat_lon() -> tuple[np.ndarray, np.ndarray]:
    return 90.0 - 0.25 * np.arange(721), 0.25 * np.arange(1440)


def hours_range(hours: int) -> list[dt.datetime]:
    return [START + dt.timedelta(hours=i) for i in range(hours)]


def source_url(source: str) -> str:
    return ARCO_URL if source == "net" else str(LOCAL_COPY)


def out_path(scenario: str, source: str, tool: str, hours: int) -> Path:
    ext = "parquet" if SCENARIOS[scenario]["kind"] in ("parquet", "shapes") else "npz"
    return OUT / f"{scenario}_{source}_{hours}h_{tool}.{ext}"


# ------------------------------------------------------------------------------------------------------------------
# request counters (xarray / zarr-python 3 / zarrs go through fsspec's aiohttp filesystem)
# ------------------------------------------------------------------------------------------------------------------
class FsspecCounter:
    """Counts the HTTP GETs (and the body bytes returned) of ``fsspec.implementations.http.HTTPFileSystem._cat_file``,
    which is what zarr-python 3 calls for every metadata and chunk read."""

    def __init__(self) -> None:
        self.requests = 0
        self.bytes = 0
        self.not_found = 0

    def install(self) -> None:
        from fsspec.implementations.http import HTTPFileSystem
        original = HTTPFileSystem._cat_file
        counter = self

        async def counted(self_, url, start=None, end=None, **kwargs):
            counter.requests += 1
            try:
                data = await original(self_, url, start=start, end=end, **kwargs)
            except FileNotFoundError:
                counter.not_found += 1
                raise
            counter.bytes += len(data)
            return data

        HTTPFileSystem._cat_file = counted

    def result(self) -> dict[str, int]:
        return dict(requests=self.requests, bytes=self.bytes, not_found=self.not_found)


# ------------------------------------------------------------------------------------------------------------------
# canonical outputs
# ------------------------------------------------------------------------------------------------------------------
def f32_digest(values: np.ndarray) -> int:
    return zlib.crc32(np.ascontiguousarray(values, dtype=np.float32).tobytes())


def save_points(path: Path, values: np.ndarray, nlat: np.ndarray, nlon: np.ndarray) -> None:
    """values: float32 (T, P) or (T, L, P); nlat / nlon: the grid coordinates of the cell each point read (P,)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    np.savez(path, values=np.ascontiguousarray(values, dtype=np.float32), nlat=nlat.astype(np.float64),
             nlon=nlon.astype(np.float64))


def save_field(path: Path, values: np.ndarray) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    np.savez(path, values=np.ascontiguousarray(values, dtype=np.float32).reshape(721, 1440))


def long_table(variable: str, when: dt.datetime, values: np.ndarray):
    """The long-format table of one field (one row group): shortName, datetime, Latitudes, Longitudes, Values.

    Same column names and types as ``gribtoarrow``'s ``get_data()`` plus the two identifying columns; NaN -> null."""
    import pyarrow as pa
    lat, lon = grid_lat_lon()
    n = values.size
    v = np.asarray(values, dtype=np.float32).reshape(-1)
    return pa.table({
        "shortName": pa.repeat(pa.scalar(variable, pa.string()), n),
        "datetime": pa.repeat(pa.scalar(when, pa.timestamp("us")), n),
        "Latitudes": pa.array(np.repeat(lat, 1440)),
        "Longitudes": pa.array(np.tile(lon, 721)),
        "Values": pa.array(v.astype(np.float64), mask=np.isnan(v)),
    })


def parquet_writer(path: Path, schema):
    import pyarrow.parquet as pq
    path.parent.mkdir(parents=True, exist_ok=True)
    return pq.ParquetWriter(str(path), schema, compression="zstd", compression_level=3)  # as the GRIB benchmarks


def parquet_digest(path: Path) -> dict[str, Any]:
    """Per (variable, hour) digest of a Parquet file or dataset directory: rows and crc32 of the float32 bit patterns
    of Latitudes, Longitudes and Values (nulls -> NaN), read one row group at a time.  The file layout (row groups,
    files, order) does not matter, only that each row group holds one field."""
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    files = [path] if path.is_file() else sorted(path.rglob("*.parquet"))
    out: dict[str, Any] = {}
    rows = 0
    for f in files:
        pf = pq.ParquetFile(str(f))
        for g in range(pf.num_row_groups):
            t = pf.read_row_group(g, columns=["shortName", "datetime", "Latitudes", "Longitudes", "Values"])
            names = pc.unique(t["shortName"].combine_chunks().dictionary_decode()
                              if hasattr(t["shortName"].type, "index_type") else t["shortName"])
            times = pc.unique(t["datetime"])
            assert len(names) == 1 and len(times) == 1, f"row group of {f} holds several fields"
            key = f"{names[0].as_py()}|{times[0].as_py().isoformat()}"
            assert key not in out, f"duplicate field {key}"
            vals = t["Values"].combine_chunks().fill_null(float("nan")).to_numpy(zero_copy_only=False)
            lat = t["Latitudes"].combine_chunks().to_numpy(zero_copy_only=False)
            lon = t["Longitudes"].combine_chunks().to_numpy(zero_copy_only=False)
            f32 = vals.astype(np.float32)
            assert np.array_equal(f32.astype(np.float64), vals, equal_nan=True), "Values are not float32 exact"
            canon = np.where(np.isnan(f32), np.float32("nan"), f32)
            out[key] = dict(rows=int(t.num_rows), values=f32_digest(canon), lat=f32_digest(lat), lon=f32_digest(lon))
            rows += t.num_rows
    return dict(rows=rows, fields=out)


def machine_info() -> dict[str, Any]:
    import platform
    import subprocess
    info: dict[str, Any] = dict(platform=platform.platform(), python=platform.python_version(),
                                cpu_count=os.cpu_count())
    try:
        info["cpu"] = subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True,
                                     text=True).stdout.strip()
        info["memory_gb"] = int(subprocess.run(["sysctl", "-n", "hw.memsize"], capture_output=True,
                                               text=True).stdout) / 2**30
    except Exception:
        pass
    from importlib.metadata import PackageNotFoundError, version
    versions = {}
    for p in ("gribtoarrow", "xarray", "zarr", "zarrs", "tensorstore", "dask", "fsspec", "aiohttp", "numpy", "pyarrow",
              "numcodecs", "blosc2"):
        try:
            versions[p] = version(p)
        except PackageNotFoundError:
            pass
    info["versions"] = versions
    return info
