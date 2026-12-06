"""Quick codec/dtype probe of a few public stores (metadata only) to check library codec coverage."""
import json
import urllib.request


def get(u):
    try:
        return urllib.request.urlopen(u, timeout=20).read()
    except Exception:
        return None


def summarize_v2(zm):
    out = {}
    for k, v in zm["metadata"].items():
        if k.endswith(".zarray"):
            c = v["compressor"]
            key = (
                json.dumps({a: b for a, b in c.items() if a in ("id", "cname", "shuffle")}) if c else "none",
                json.dumps([f["id"] for f in v["filters"]]) if v["filters"] else "[]",
                v["dtype"],
            )
            out[key] = out.get(key, 0) + 1
    return out


STORES = {
    "WB2 era5 64x32": "https://storage.googleapis.com/weatherbench2/datasets/era5/1959-2023_01_10-6h-64x32_equiangular_conservative.zarr",
    "WB2 era5 0.25deg": "https://storage.googleapis.com/weatherbench2/datasets/era5/1959-2022-full_37-1h-0p25deg-chunk-1.zarr-v2",
    "ARCO ar": "https://storage.googleapis.com/gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3",
    "ARCO co": "https://storage.googleapis.com/gcp-public-data-arco-era5/co/single-level-reanalysis.zarr",
    "HRRR (v2 array)": "https://hrrrzarr.s3.amazonaws.com/sfc/20240101/20240101_00z_anl.zarr/2m_above_ground/TMP/2m_above_ground/TMP/.zarray",
    "dynamical GFS (v3)": "https://data.dynamical.org/noaa/gfs/forecast/latest.zarr/zarr.json",
}
for name, u in STORES.items():
    zm = get(u + "/.zmetadata")
    if zm:
        print(name, "v2 consolidated (compressor, filters, dtype): count", summarize_v2(json.loads(zm)))
        continue
    z = get(u if u.endswith(("json", ".zarray")) else u + "/zarr.json")
    if z:
        j = json.loads(z)
        keys = ("zarr_format", "compressor", "filters", "dtype", "chunks")
        print(name, "->", {k: j[k] for k in keys if k in j} or list(j)[:8])
    else:
        print(name, "unreachable")
