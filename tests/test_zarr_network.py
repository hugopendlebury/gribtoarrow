"""Live equivalence of `ZarrReader` with xarray + zarr-python 3 on real public stores.

Skipped unless run with ``-m network`` (or GRIBTOARROW_NETWORK=1), and skipped cleanly when xarray, zarr, fsspec or
aiohttp are not installed. Values are compared bit for bit (float32 widened to float64 is exact), as are the
coordinates and decoded times. ARCO ERA5 downloads about 0.5 GB (3 hourly chunks of ``temperature`` read twice).

Stores: ARCO-ERA5 (Zarr v2, blosc, 2-D and 3-D variables), Dynamical.org GFS (Zarr v3, sharded, init_time / lead_time)
and WeatherBench2 (dimensions stored ``(time, longitude, latitude)``).
"""

from __future__ import annotations

import datetime
from typing import Any

import pyarrow as pa
import pytest

from gribtoarrow import ZarrReader

pytestmark = pytest.mark.network

ARCO = "https://storage.googleapis.com/gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3"
GFS = "https://data.dynamical.org/noaa/gfs/forecast/latest.zarr"
WB2 = "https://storage.googleapis.com/weatherbench2/datasets/era5/1959-2022-6h-64x32_equiangular_conservative.zarr"

N_POINTS = 100

# One expected 2-D field: (valid time, level or None) -> the xarray DataArray (spatial dimensions only, in stored order)
Expected = dict[tuple[datetime.datetime, int | None], Any]


def _xarray() -> Any:
    pytest.importorskip("zarr", minversion="3")
    pytest.importorskip("fsspec")
    pytest.importorskip("aiohttp")
    return pytest.importorskip("xarray")


def _dt(value: Any) -> datetime.datetime:
    import numpy as np

    return np.datetime64(value, "us").astype(datetime.datetime)


def _points(lon_max: float = 359.0) -> pa.Table:
    import numpy as np

    rng = np.random.default_rng(42)
    lat = rng.uniform(-85, 85, N_POINTS).round(4)
    lon = rng.uniform(1, lon_max, N_POINTS).round(4)
    return pa.table({"lat": lat, "lon": lon})


def _f32_bits(values: Any) -> Any:
    """float32 bit patterns of a pyarrow array or numpy array; every NaN / null becomes one canonical NaN."""
    import numpy as np

    arr = values.to_numpy(zero_copy_only=False) if isinstance(values, (pa.Array, pa.ChunkedArray)) else np.asarray(values)
    arr = arr.astype(np.float64)  # NaN for null
    f32 = arr.astype(np.float32)
    # the widening is exact for float32 data: it has to round trip
    assert np.array_equal(f32.astype(np.float64), arr, equal_nan=True)
    f32[np.isnan(f32)] = np.float32("nan")
    return f32.view(np.uint32)


def _flat_coords(da: Any) -> tuple[Any, Any]:
    """Latitude and longitude of every cell of a 2-D field, in the C order of its stored dimensions."""
    xr = _xarray()
    lat, lon = xr.broadcast(da["latitude"], da["longitude"])
    return lat.transpose(*da.dims).values.ravel(), lon.transpose(*da.dims).values.ravel()


def _check_get_data(reader: ZarrReader, expected: Expected) -> None:
    import numpy as np

    fields = list(reader)
    got = {(f.valid_time, None if f.level is None else int(f.level)): f for f in fields}
    assert len(got) == len(fields) == len(expected), (sorted(got, key=str), sorted(expected, key=str))
    assert set(got) == set(expected)
    for key, field in got.items():
        da = expected[key]
        table = field.get_data()
        lat, lon = _flat_coords(da)
        assert table.num_rows == da.size
        assert np.array_equal(table.column("Latitudes").to_numpy(), lat)
        assert np.array_equal(table.column("Longitudes").to_numpy(), lon)
        assert np.array_equal(_f32_bits(table.column("Values")), _f32_bits(da.values.ravel())), key


def _check_points(table: pa.Table, expected: Expected, points: pa.Table) -> None:
    """``table`` (extract_points) against nearest cell values taken from the xarray fields."""
    import numpy as np

    xr = _xarray()
    some = next(iter(expected.values()))
    plat = xr.DataArray(points.column("lat").to_numpy(), dims="point")
    plon = xr.DataArray(points.column("lon").to_numpy(), dims="point")
    # the data lon may be -180..180: nearest on the longitude as stored, after wrapping the query
    lons = some["longitude"].values
    qlon = plon if float(lons.min()) >= 0 else ((plon + 180) % 360) - 180
    n = points.num_rows
    assert table.num_rows == n * len(expected)

    rows: dict[tuple[datetime.datetime, int | None, float, float], int] = {}
    times = [_dt(v) for v in table.column("datetime").to_numpy(zero_copy_only=False)]
    levels = table.column("level").to_pylist()
    has_level = any(level is not None for _, level in expected)
    lat_in, lon_in = table.column("lat").to_numpy(), table.column("lon").to_numpy()
    for i in range(table.num_rows):
        level = levels[i]
        rows[(times[i], level if has_level else None, float(lat_in[i]), float(lon_in[i]))] = i
    assert len(rows) == table.num_rows

    values = table.column("value")
    near_lat = table.column("nearestlatitude").to_numpy()
    near_lon = table.column("nearestlongitude").to_numpy()
    for (when, level), da in expected.items():
        picked = da.sel(latitude=plat, longitude=qlon, method="nearest")
        want_bits = _f32_bits(picked.values)
        for p in range(n):
            row = rows[(when, level, float(points.column("lat")[p].as_py()), float(points.column("lon")[p].as_py()))]
            assert near_lat[row] == picked["latitude"].values[p]
            assert near_lon[row] == picked["longitude"].values[p]
            assert _f32_bits(values.slice(row, 1))[0] == want_bits[p], (when, level, p)
    assert np.all(table.column("distance").to_numpy() >= 0)


def _arco_expected(ds: Any, variable: str, hours: list[datetime.datetime], levels: list[int] | None) -> Expected:
    out: Expected = {}
    da = ds[variable].sel(time=[hours_ for hours_ in hours])
    if levels is not None:
        da = da.sel(level=levels)
    da = da.load()
    for t in hours:
        for level in levels or [None]:
            field = da.sel(time=t)
            if level is not None:
                field = field.sel(level=level)
            out[(t, level)] = field
    return out


@pytest.fixture(scope="module")
def arco_ds() -> Any:
    xr = _xarray()
    return xr.open_zarr(ARCO, consolidated=True)


HOURS = [datetime.datetime(2020, 1, 1, h) for h in (0, 1, 2)]
LEVELS = [500, 850]


@pytest.fixture(scope="module")
def arco_2d(arco_ds: Any) -> Expected:
    return _arco_expected(arco_ds, "2m_temperature", HOURS, None)


@pytest.fixture(scope="module")
def arco_3d(arco_ds: Any) -> Expected:
    return _arco_expected(arco_ds, "temperature", HOURS, LEVELS)


def test_arco_coordinates_and_times_match_xarray(arco_ds: Any) -> None:
    import numpy as np

    reader = ZarrReader(ARCO, variables=["2m_temperature", "temperature"])
    assert reader.zarr_format == 2
    fields = list(reader.where(variable="2m_temperature", valid_time=HOURS))
    assert [f.valid_time for f in fields] == HOURS  # decoded "hours since 1900-01-01" equals xarray's decoding
    xr_times = [_dt(v) for v in arco_ds["time"].sel(time=HOURS).values]
    assert xr_times == HOURS
    table = fields[0].get_data()
    lat, lon = _flat_coords(arco_ds["2m_temperature"].isel(time=0))
    assert np.array_equal(table.column("Latitudes").to_numpy(), lat)
    assert np.array_equal(table.column("Longitudes").to_numpy(), lon)


def test_arco_get_data_2d(arco_2d: Expected) -> None:
    _check_get_data(ZarrReader(ARCO, variables="2m_temperature").where(valid_time=HOURS), arco_2d)


def test_arco_get_data_3d(arco_3d: Expected) -> None:
    _check_get_data(ZarrReader(ARCO, variables="temperature").where(valid_time=HOURS, level=LEVELS), arco_3d)


def test_arco_extract_points_2d(arco_2d: Expected) -> None:
    points = _points()
    reader = ZarrReader(ARCO, variables="2m_temperature")
    _check_points(reader.extract_points(points, valid_time=HOURS), arco_2d, points)


def test_arco_extract_points_3d(arco_3d: Expected) -> None:
    points = _points()
    reader = ZarrReader(ARCO, variables="temperature")
    got = reader.extract_points(points, valid_time=HOURS, level=LEVELS)
    _check_points(got, arco_3d, points)
    # and it downloaded blocks, not the three 85 MB chunks
    assert reader.store.stats.bytes < 3 * 85e6


# ---------------------------------------------------------------------------------------------------------------------
# Dynamical.org GFS (Zarr v3, sharded; init_time x lead_time)
# ---------------------------------------------------------------------------------------------------------------------

GFS_INIT = datetime.datetime(2026, 12, 1, 0)
GFS_LEADS = [datetime.timedelta(0), datetime.timedelta(hours=1)]


@pytest.fixture(scope="module")
def gfs_expected() -> Expected:
    xr = _xarray()
    ds = xr.open_zarr(GFS)
    da = ds["temperature_2m"].sel(init_time=GFS_INIT, lead_time=GFS_LEADS).load()
    out: Expected = {}
    for lead in GFS_LEADS:
        out[(GFS_INIT + lead, None)] = da.sel(lead_time=lead)
    return out


def _gfs_reader() -> ZarrReader:
    return ZarrReader(GFS, variables="temperature_2m").sel(init_time=GFS_INIT, lead_time=GFS_LEADS)


def test_gfs_sharded_v3_get_data(gfs_expected: Expected) -> None:
    reader = _gfs_reader()
    assert reader.zarr_format == 3
    fields = list(reader)
    assert [f.reference_time for f in fields] == [GFS_INIT, GFS_INIT]
    _check_get_data(_gfs_reader(), gfs_expected)


def test_gfs_sharded_v3_extract_points(gfs_expected: Expected) -> None:
    import numpy as np

    rng = np.random.default_rng(7)
    points = pa.table({"lat": rng.uniform(-85, 85, N_POINTS).round(4), "lon": rng.uniform(-179, 179, N_POINTS).round(4)})
    reader = ZarrReader(GFS, variables="temperature_2m")
    got = reader.extract_points(points, reference_time=GFS_INIT, step=[0, 1])
    _check_points(got, gfs_expected, points)


# ---------------------------------------------------------------------------------------------------------------------
# WeatherBench2 (dimensions (time, longitude, latitude): longitude-major rows)
# ---------------------------------------------------------------------------------------------------------------------

WB2_TIMES = [datetime.datetime(2020, 1, 1, 0), datetime.datetime(2020, 1, 1, 6), datetime.datetime(2020, 1, 1, 12)]


@pytest.fixture(scope="module")
def wb2_expected() -> Expected:
    xr = _xarray()
    ds = xr.open_zarr(WB2)
    da = ds["2m_temperature"].sel(time=WB2_TIMES).load()
    assert da.dims == ("time", "longitude", "latitude")
    return {(t, None): da.sel(time=t) for t in WB2_TIMES}


def test_weatherbench2_get_data_longitude_major(wb2_expected: Expected) -> None:
    _check_get_data(ZarrReader(WB2, variables="2m_temperature").where(valid_time=WB2_TIMES), wb2_expected)


def test_weatherbench2_extract_points(wb2_expected: Expected) -> None:
    points = _points(lon_max=355.0)  # the grid ends at 354.375: nearest across the 0/360 seam is a separate case
    reader = ZarrReader(WB2, variables="2m_temperature")
    _check_points(reader.extract_points(points, valid_time=WB2_TIMES), wb2_expected, points)
