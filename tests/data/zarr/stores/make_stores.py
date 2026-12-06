"""Generate small CF-style Zarr fixture stores for the ZarrReader tests (T2.3).

Run with a scratch environment that has xarray, zarr>=3, numcodecs, numpy and
pandas (see README.md). Writes the stores next to this file and the expected
decoded results into ``expected/``. Everything is deterministic: fixed seeds,
no timestamps, no attributes that depend on the clock or the machine.
"""

from __future__ import annotations

import json
import shutil
import warnings
from pathlib import Path

import numcodecs
import numpy as np
import xarray as xr
from zarr.codecs import BloscCodec, BytesCodec, Crc32cCodec, ShardingCodec, ZstdCodec

import zarr

# Informational zarr warnings: consolidated metadata is outside the v3 spec, and
# sharding disables partial writes. Neither affects the fixtures.
warnings.filterwarnings("ignore", message="Consolidated metadata is currently not part")
warnings.filterwarnings("ignore", message="Combining a `sharding_indexed` codec")

HERE = Path(__file__).resolve().parent
EXPECTED = HERE / "expected"

BLOSC_LZ4 = numcodecs.Blosc(cname="lz4", clevel=5, shuffle=numcodecs.Blosc.SHUFFLE)


# --------------------------------------------------------------------------
# helpers
# --------------------------------------------------------------------------


def since(times, epoch: str, unit: str) -> np.ndarray:
    """Integer count of ``unit`` between ``times`` and ``epoch`` (int64)."""
    delta = np.asarray(times, "datetime64[s]") - np.datetime64(epoch, "s")
    return (delta // np.timedelta64(1, unit)).astype(np.int64)


def field(rng: np.random.Generator, lead: tuple[int, ...], lat, lon, base, amp, noise):
    """Smooth lat/lon pattern plus seeded noise. ``lead`` are the leading dims."""
    la = np.radians(np.asarray(lat, float))[:, None]
    lo = np.radians(np.asarray(lon, float))[None, :]
    pattern = base + amp * np.cos(la) * np.cos(lo - 0.3) + 0.5 * amp * np.sin(la)
    return pattern + rng.normal(0.0, noise, size=lead + pattern.shape)


def lcc_inverse(x, y, lat0=38.5, lon0=-97.5, lat1=38.5, lat2=38.5, radius=6371229.0):
    """Lambert conformal conic (spherical, two standard parallels): metres -> lat/lon."""
    phi1, phi2, phi0 = np.radians([lat1, lat2, lat0])
    if abs(phi1 - phi2) < 1e-12:
        n = np.sin(phi1)
    else:
        n = np.log(np.cos(phi1) / np.cos(phi2)) / np.log(
            np.tan(np.pi / 4 + phi2 / 2) / np.tan(np.pi / 4 + phi1 / 2)
        )
    big_f = np.cos(phi1) * np.tan(np.pi / 4 + phi1 / 2) ** n / n
    rho0 = radius * big_f / np.tan(np.pi / 4 + phi0 / 2) ** n
    xx, yy = np.meshgrid(x, y)
    rho = np.hypot(xx, rho0 - yy)
    theta = np.arctan2(xx, rho0 - yy)
    t = (rho / (radius * big_f)) ** (1.0 / n)
    lat = np.degrees(np.pi / 2 - 2 * np.arctan(t))
    lon = lon0 + np.degrees(theta / n)
    return np.round(lat, 6), np.round(lon, 6)


def write_v2(ds: xr.Dataset, path: Path, encoding: dict, **kwargs) -> None:
    ds.to_zarr(path, zarr_format=2, consolidated=True, encoding=encoding, **kwargs)


# --------------------------------------------------------------------------
# 1. ERA5-like, Zarr v2, ARCO layout
# --------------------------------------------------------------------------


def make_era5_like(stem: str = "era5_like_v2", compressor=BLOSC_LZ4) -> None:
    rng = np.random.default_rng(1001)
    lat = np.arange(90, -91, -5, dtype=np.float64)  # 90 -> -90 (37)
    lon = np.arange(0, 360, 5, dtype=np.float64)  # 0 -> 355 (72)
    times = np.array(["2020-06-01T00", "2020-06-01T06"], "datetime64[h]")
    levels = np.array([1000, 500, 250], dtype=np.int64)

    t2m = field(rng, (2,), lat, lon, 280.0, 12.0, 0.4).astype(np.float32)
    t3 = field(rng, (2, 3), lat, lon, 240.0, 15.0, 0.4).astype(np.float32)
    t3 -= (np.arange(3, dtype=np.float32) * 10.0)[None, :, None, None]

    ds = xr.Dataset(
        data_vars={
            "2m_temperature": (
                ("time", "latitude", "longitude"),
                t2m,
                {"units": "K", "long_name": "2 metre temperature", "standard_name": "air_temperature"},
            ),
            "temperature": (
                ("time", "level", "latitude", "longitude"),
                t3,
                {"units": "K", "long_name": "Temperature", "standard_name": "air_temperature"},
            ),
        },
        coords={
            "time": (
                ("time",),
                since(times, "1900-01-01", "h"),
                {"units": "hours since 1900-01-01", "calendar": "proleptic_gregorian", "standard_name": "time"},
            ),
            "level": (("level",), levels, {"units": "hPa", "long_name": "pressure_level"}),
            "latitude": (("latitude",), lat, {"units": "degrees_north", "standard_name": "latitude"}),
            "longitude": (("longitude",), lon, {"units": "degrees_east", "standard_name": "longitude"}),
        },
    )
    path = HERE / f"{stem}.zarr"
    enc = {
        "2m_temperature": {"chunks": (1, 37, 72), "compressors": compressor, "_FillValue": np.nan},
        "temperature": {"chunks": (1, 3, 37, 72), "compressors": compressor, "_FillValue": np.nan},
        "time": {"chunks": (2,)},
        "level": {"chunks": (3,)},
        "latitude": {"chunks": (37,)},
        "longitude": {"chunks": (72,)},
    }
    write_v2(ds, path, enc)
    # One chunk is deliberately absent (as if never written): time index 1 of 2m_temperature.
    (path / "2m_temperature" / "1.0.0").unlink()


# --------------------------------------------------------------------------
# 2. WeatherBench2-like 64x32, Zarr v2, (time, longitude, latitude)
# --------------------------------------------------------------------------


def make_wb2_like() -> None:
    rng = np.random.default_rng(1002)
    lat = np.arange(32) * 5.625 - 87.1875  # ascending, equiangular cell centres
    lon = np.arange(64) * 5.625  # 0 -> 354.375
    times = np.array(["2021-01-01T00", "2021-01-01T06"], "datetime64[h]")

    t2m = field(rng, (2,), lat, lon, 275.0, 10.0, 0.3).astype(np.float32)
    # field() returns (lat, lon) order, so transpose into (time, longitude, latitude).
    t2m = np.transpose(t2m, (0, 2, 1))
    lsm = (field(rng, (), lat, lon, 0.4, 0.6, 0.0) > 0.4).astype(np.float32)
    lsm = np.ascontiguousarray(lsm.T)

    ds = xr.Dataset(
        data_vars={
            "2m_temperature": (
                ("time", "longitude", "latitude"),
                t2m,
                {"units": "K", "long_name": "2 metre temperature"},
            ),
            "land_sea_mask": (
                ("longitude", "latitude"),
                lsm,
                {"units": "1", "long_name": "land-sea mask"},
            ),
        },
        coords={
            "time": (
                ("time",),
                since(times, "1959-01-01", "h"),
                {"units": "hours since 1959-01-01", "calendar": "proleptic_gregorian", "standard_name": "time"},
            ),
            "longitude": (("longitude",), lon, {"units": "degrees_east", "standard_name": "longitude"}),
            "latitude": (("latitude",), lat, {"units": "degrees_north", "standard_name": "latitude"}),
        },
    )
    enc = {
        "2m_temperature": {"chunks": (1, 64, 32), "compressors": BLOSC_LZ4, "_FillValue": np.nan},
        "land_sea_mask": {"chunks": (64, 32), "compressors": BLOSC_LZ4, "_FillValue": np.nan},
    }
    write_v2(ds, HERE / "wb2_like_lonlat_v2.zarr", enc)


# --------------------------------------------------------------------------
# 3. Dynamical-like, Zarr v3, -180..180 longitudes, zstd, valid_time 2-D
# --------------------------------------------------------------------------


def make_pm180_v3() -> None:
    rng = np.random.default_rng(1003)
    lat = np.arange(-90, 91, 5, dtype=np.float64)  # ascending (37)
    lon = np.arange(-180, 180, 5, dtype=np.float64)  # -180 -> 175 (72)
    inits = np.array(["2026-11-30T00", "2026-11-30T12"], "datetime64[s]")
    lead_hours = np.array([0, 6], dtype=np.int64)

    init_s = since(inits, "1970-01-01", "s")
    valid = init_s[:, None] + lead_hours[None, :] * 3600
    temp = field(rng, (2, 2), lat, lon, 270.0, 14.0, 0.5)

    ds = xr.Dataset(
        data_vars={
            "temperature_2m": (
                ("init_time", "lead_time", "latitude", "longitude"),
                temp,
                {"units": "K", "long_name": "Temperature at 2 m"},
            ),
        },
        coords={
            "init_time": (
                ("init_time",),
                init_s,
                {"units": "seconds since 1970-01-01", "calendar": "proleptic_gregorian"},
            ),
            "lead_time": (("lead_time",), lead_hours, {"units": "hours", "long_name": "forecast lead time"}),
            "latitude": (("latitude",), lat, {"units": "degrees_north"}),
            "longitude": (("longitude",), lon, {"units": "degrees_east"}),
            "valid_time": (
                ("init_time", "lead_time"),
                valid,
                {"units": "seconds since 1970-01-01", "calendar": "proleptic_gregorian"},
            ),
        },
    )
    enc = {
        "temperature_2m": {"chunks": (1, 1, 37, 72), "compressors": ZstdCodec(level=1)},
    }
    ds.to_zarr(HERE / "pm180_v3.zarr", zarr_format=3, consolidated=True, encoding=enc)


# --------------------------------------------------------------------------
# 4. Dynamical GFS-like, Zarr v3, sharding_indexed (written with zarr-python)
# --------------------------------------------------------------------------


def make_sharded_v3(stem: str = "sharded_v3", blocksize: int = 0, inner=(1, 18, 36)) -> None:
    rng = np.random.default_rng(1004)
    lat = 87.5 - 5.0 * np.arange(36)  # descending cell centres (36)
    lon = 2.5 + 5.0 * np.arange(72)  # 0..360 convention (72)
    hours = np.array([0, 6, 12, 18], dtype=np.int64)  # time axis, 4 steps
    data = field(rng, (4,), lat, lon, 285.0, 9.0, 0.3).astype(np.float32)
    # Fill is a sentinel, not NaN: zarr never treats NaN as equal to the fill value, so an
    # all-NaN inner chunk would be written. With -9999 the inner chunk (time 1, lat 0..17,
    # lon 0..35) is all fill and is left out of the shard index.
    fill = np.float32(-9999.0)
    data[1, 0 : inner[1], 0 : inner[2]] = fill

    path = HERE / f"{stem}.zarr"
    root = zarr.open_group(str(path), mode="w", zarr_format=3)
    sharding = ShardingCodec(
        chunk_shape=inner,
        codecs=[BytesCodec(endian="little"), BloscCodec(cname="zstd", clevel=3, shuffle="shuffle", blocksize=blocksize)],
        index_codecs=[BytesCodec(endian="little"), Crc32cCodec()],
        index_location="end",
    )
    arr = root.create_array(
        "temperature_2m",
        shape=data.shape,
        dtype="float32",
        chunks=(2, 36, 72),  # shard shape: 2 times x whole grid
        serializer=sharding,
        compressors=None,  # no outer zstd(level 0) wrapper, the shard is the outer codec
        fill_value=fill,
        dimension_names=["time", "latitude", "longitude"],
        attributes={"units": "K", "long_name": "Temperature at 2 m", "_FillValue": float(fill)},
    )
    arr[:] = data

    coords = {
        "time": (hours, ["time"], {"units": "hours since 2020-01-01 00:00:00", "calendar": "proleptic_gregorian"}),
        "latitude": (lat, ["latitude"], {"units": "degrees_north"}),
        "longitude": (lon, ["longitude"], {"units": "degrees_east"}),
    }
    for name, (values, dims, attrs) in coords.items():
        c = root.create_array(
            name,
            shape=values.shape,
            dtype=values.dtype,
            chunks=values.shape,
            compressors=None,
            dimension_names=dims,
            attributes=attrs,
        )
        c[:] = values
    zarr.consolidate_metadata(str(path))


# --------------------------------------------------------------------------
# 5. HRRR-like curvilinear, Zarr v2, Lambert conformal with 2-D lat/lon
# --------------------------------------------------------------------------


def make_curvilinear_v2() -> None:
    rng = np.random.default_rng(1005)
    x = -43500.0 + 3000.0 * np.arange(30)  # metres
    y = -28500.0 + 3000.0 * np.arange(20)  # metres
    lat, lon = lcc_inverse(x, y)
    hours = np.arange(3, dtype=np.int64)

    t2m = field(rng, (3,), np.arange(20), np.arange(30), 268.0, 8.0, 0.3).astype(np.float32)
    psfc = field(rng, (3,), np.arange(20), np.arange(30), 98000.0, 900.0, 40.0).astype(np.float32)

    ds = xr.Dataset(
        data_vars={
            "2m_temperature": (
                ("time", "y", "x"),
                t2m,
                {"units": "K", "long_name": "2 metre temperature", "grid_mapping": "lambert_conformal_conic"},
            ),
            "surface_pressure": (
                ("time", "y", "x"),
                psfc,
                {"units": "Pa", "long_name": "surface pressure", "grid_mapping": "lambert_conformal_conic"},
            ),
            "lambert_conformal_conic": (
                (),
                np.int32(0),
                {
                    "grid_mapping_name": "lambert_conformal_conic",
                    "standard_parallel": np.array([38.5, 38.5]),
                    "latitude_of_projection_origin": 38.5,
                    "longitude_of_central_meridian": -97.5,
                    "earth_radius": 6371229.0,
                },
            ),
        },
        coords={
            "time": (
                ("time",),
                hours,
                {"units": "hours since 2024-06-01 00:00:00", "calendar": "gregorian", "standard_name": "time"},
            ),
            "x": (("x",), x, {"units": "m", "standard_name": "projection_x_coordinate", "axis": "X"}),
            "y": (("y",), y, {"units": "m", "standard_name": "projection_y_coordinate", "axis": "Y"}),
            "latitude": (("y", "x"), lat, {"units": "degrees_north", "standard_name": "latitude"}),
            "longitude": (("y", "x"), lon, {"units": "degrees_east", "standard_name": "longitude"}),
        },
    )
    enc = {
        "2m_temperature": {"chunks": (1, 20, 30), "compressors": BLOSC_LZ4, "_FillValue": np.nan},
        "surface_pressure": {"chunks": (1, 20, 30), "compressors": BLOSC_LZ4, "_FillValue": np.nan},
    }
    write_v2(ds, HERE / "curvilinear_v2.zarr", enc)


# --------------------------------------------------------------------------
# 6. int16 with scale/offset/fill, ensemble "number" and "level" (hPa), Zarr v2
# --------------------------------------------------------------------------


def make_packed_int16_v2() -> None:
    rng = np.random.default_rng(1006)
    lat = np.arange(55, 35, -1, dtype=np.float64)  # descending regional (20)
    lon = np.arange(-10, 20, 1, dtype=np.float64)  # -10 -> 19 (30)
    members = np.arange(3, dtype=np.int64)
    levels = np.array([500, 850], dtype=np.int64)

    temp = field(rng, (3, 2), lat, lon, 265.0, 6.0, 0.4)
    temp -= (np.arange(2) * 8.0)[None, :, None, None]
    # Points that are fill (NaN) in the decoded result: encoded as the _FillValue.
    temp[0, 0, 0, 0] = np.nan
    temp[2, 1, 5:7, 10] = np.nan
    temp[1, :, -1, -1] = np.nan

    ds = xr.Dataset(
        data_vars={
            "temperature_packed": (
                ("number", "level", "latitude", "longitude"),
                temp,
                {"long_name": "Temperature (packed)", "units": "K"},
            ),
        },
        coords={
            "number": (("number",), members, {"long_name": "ensemble member numerical id"}),
            "level": (("level",), levels, {"units": "hPa", "long_name": "pressure level"}),
            "latitude": (("latitude",), lat, {"units": "degrees_north"}),
            "longitude": (("longitude",), lon, {"units": "degrees_east"}),
        },
    )
    enc = {
        "temperature_packed": {
            "dtype": "int16",
            "scale_factor": 0.01,
            "add_offset": 260.0,
            "_FillValue": -32768,
            "chunks": (1, 2, 20, 30),
            "compressors": BLOSC_LZ4,
        },
    }
    write_v2(ds, HERE / "packed_int16_v2.zarr", enc)


# --------------------------------------------------------------------------
# 7. HRRR-like nested groups, projected x/y only, Zarr v2
# --------------------------------------------------------------------------

NESTED_LEAVES = {
    # array path -> (fill value, compress?, base, amp)
    "2m_above_ground/TMP/2m_above_ground/TMP": (-9999.0, False, 274.0, 7.0),
    "0.1_sigma_level/HAIL_max_fcst/0.1_sigma_level/HAIL_max_fcst": (-9999.0, True, 2.0, 1.5),
}


def make_hrrr_like_nested_v2() -> None:
    rng = np.random.default_rng(1007)
    x = -40500.0 + 3000.0 * np.arange(30)
    y = -28500.0 + 3000.0 * np.arange(20)
    path = HERE / "hrrr_like_nested_v2.zarr"
    root = zarr.open_group(str(path), mode="w", zarr_format=2)
    created: set[str] = set()
    for array_path, (fill, compress, base, amp) in NESTED_LEAVES.items():
        parts = array_path.split("/")
        # Intermediate groups: <level>, <level>/<var>, <level>/<var>/<level>.
        for depth in range(1, len(parts)):
            prefix = "/".join(parts[:depth])
            if prefix not in created:
                root.create_group(prefix)
                created.add(prefix)
        group, var = "/".join(parts[:-1]), parts[-1]
        data = field(rng, (), np.arange(20), np.arange(30), base, amp, 0.2).astype(np.float32)
        data[0:2, 0:3] = fill  # masked corner
        ds = xr.Dataset(
            data_vars={
                var: (
                    ("projection_y_coordinate", "projection_x_coordinate"),
                    data,
                    {"units": "K" if var == "TMP" else "kg m-2"},
                ),
            },
            coords={
                "projection_x_coordinate": (
                    ("projection_x_coordinate",),
                    x,
                    {"units": "m", "standard_name": "projection_x_coordinate"},
                ),
                "projection_y_coordinate": (
                    ("projection_y_coordinate",),
                    y,
                    {"units": "m", "standard_name": "projection_y_coordinate"},
                ),
                "time": ((), np.int64(since(["2026-12-06T00"], "1970-01-01", "h")[0]), {
                    "units": "hours since 1970-01-01", "calendar": "gregorian", "standard_name": "time",
                }),
            },
        )
        enc = {var: {"_FillValue": fill}}
        if compress:
            enc[var]["compressors"] = BLOSC_LZ4
        else:
            enc[var]["compressors"] = None  # stored raw, no compressor
        ds.to_zarr(path, group=group, mode="a", zarr_format=2, consolidated=False, encoding=enc)
    zarr.consolidate_metadata(str(path))


# --------------------------------------------------------------------------
# expected decoded results
# --------------------------------------------------------------------------


def _json_value(a):
    a = np.asarray(a)
    if np.issubdtype(a.dtype, np.datetime64):
        return np.datetime_as_string(a.astype("datetime64[s]"), unit="s").tolist()
    if np.issubdtype(a.dtype, np.timedelta64):
        return (a.astype("timedelta64[s]") / np.timedelta64(1, "s")).tolist()
    if np.issubdtype(a.dtype, np.floating):
        return a.astype(float).tolist()
    if np.issubdtype(a.dtype, np.integer):
        return a.astype(np.int64).tolist()
    return a.tolist()


def _json_attrs(attrs: dict) -> dict:
    out = {}
    for key, value in attrs.items():
        if isinstance(value, np.ndarray):
            out[key] = value.tolist()
        elif isinstance(value, np.generic):
            out[key] = value.item()
        else:
            out[key] = value
    return out


def export_expected(stem: str, zarr_format: int, members: list[tuple[str, str]]) -> None:
    """Write ``expected/<stem>.json`` and one ``expected/<stem>.<var>.bin`` per data variable.

    ``members`` is a list of (group, variable) pairs; group "" is the root group.
    Values come from xarray's fully decoded dataset (decode_cf, mask_and_scale).
    """
    zpath = HERE / f"{stem}.zarr"
    out = {
        "store": f"{stem}.zarr",
        "zarr_format": zarr_format,
        "consolidated": True,
        "coords": {},
        "variables": {},
    }
    opened: dict[str, xr.Dataset] = {}
    for group, name in members:
        if group not in opened:
            ds = xr.open_zarr(
                zpath,
                group=group or None,
                consolidated=True,
                decode_cf=True,
                mask_and_scale=True,
                decode_timedelta=True,
                chunks=None,
            )
            opened[group] = ds
            out["coords"][group] = {
                c: {
                    "dims": list(ds[c].dims),
                    "dtype": str(ds[c].dtype),
                    "attrs": _json_attrs(ds[c].attrs),
                    "values": _json_value(ds[c].values),
                }
                for c in sorted(ds.coords)
            }
        da = opened[group][name]
        values = np.ascontiguousarray(da.values, dtype="<f8")
        key = f"{group}/{name}" if group else name
        bin_name = f"{stem}.{key.replace('/', '__')}.bin"
        (EXPECTED / bin_name).write_bytes(values.tobytes())
        out["variables"][key] = {
            "group": group,
            "name": name,
            "dims": list(da.dims),
            "shape": list(da.shape),
            "dtype": str(da.dtype),
            "attrs": _json_attrs(da.attrs),
            "bin": bin_name,
            "nan_count": int(np.isnan(values).sum()),
        }
    (EXPECTED / f"{stem}.json").write_text(json.dumps(out, indent=1, sort_keys=True) + "\n")


def main() -> None:
    for old in HERE.glob("*.zarr"):
        shutil.rmtree(old)
    if EXPECTED.exists():
        shutil.rmtree(EXPECTED)
    EXPECTED.mkdir()

    make_era5_like()
    # same data, but zstd with blosc blocks of 2 KB (the chunks have 6 and 16 blocks), for the partial (block range)
    # reads. lz4 ignores small block size requests on small buffers, zstd does not.
    make_era5_like("era5_blocks_v2", numcodecs.Blosc(cname="zstd", clevel=3, shuffle=numcodecs.Blosc.SHUFFLE, blocksize=2048))
    make_wb2_like()
    make_pm180_v3()
    make_sharded_v3()
    make_sharded_v3("sharded_blocks_v3", blocksize=2048, inner=(1, 36, 72))  # inner chunks of 6 blosc blocks
    make_curvilinear_v2()
    make_packed_int16_v2()
    make_hrrr_like_nested_v2()

    export_expected(
        "era5_like_v2", 2,
        [("", "2m_temperature"), ("", "temperature")],
    )
    export_expected(
        "era5_blocks_v2", 2,
        [("", "2m_temperature"), ("", "temperature")],
    )
    export_expected(
        "wb2_like_lonlat_v2", 2,
        [("", "2m_temperature"), ("", "land_sea_mask")],
    )
    export_expected("pm180_v3", 3, [("", "temperature_2m")])
    export_expected("sharded_v3", 3, [("", "temperature_2m")])
    export_expected("sharded_blocks_v3", 3, [("", "temperature_2m")])
    export_expected(
        "curvilinear_v2", 2,
        [("", "2m_temperature"), ("", "surface_pressure"), ("", "lambert_conformal_conic")],
    )
    export_expected("packed_int16_v2", 2, [("", "temperature_packed")])
    export_expected(
        "hrrr_like_nested_v2", 2,
        [(group, var) for group, var in (k.rsplit("/", 1) for k in NESTED_LEAVES)],
    )


if __name__ == "__main__":
    main()
