"""`to_xarray()` of GRIB messages and Zarr fields."""

from pathlib import Path

import pytest

from gribtoarrow import GribReader, ZarrReader, _core

np = pytest.importorskip("numpy")
xr = pytest.importorskip("xarray")

HERE = Path(__file__).parent
STORES = HERE / "data" / "zarr" / "stores"
NEEDS_ZARR = pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")
GFS = "gep01.t00z.pgrb2a.0p50.f003"


def first(path, grid_type=None):
    for message in GribReader(str(HERE / path)):
        if grid_type is None or message.get_string_parameter_or_default("gridType") == grid_type:
            return message
    raise AssertionError(f"no {grid_type} message in {path}")


def test_regular_grid():
    message = first(GFS)
    da = message.to_xarray()
    grid = message.to_numpy_grid()
    assert isinstance(da, xr.DataArray)
    np.testing.assert_array_equal(da.values, grid.values)
    assert da.dims == ("latitude", "longitude")
    np.testing.assert_array_equal(da["latitude"].values, grid.lat)
    np.testing.assert_array_equal(da["longitude"].values, grid.lon)
    assert da["latitude"].attrs["units"] == "degrees_north"
    assert da["longitude"].attrs["standard_name"] == "longitude"
    assert da.name == message.variable
    assert da.attrs["units"] == message.units
    assert da.attrs["GRIB_paramId"] == message.try_get_key("paramId")
    assert da.attrs["GRIB_shortName"] == message.variable
    assert da.attrs["GRIB_gridType"] == "regular_ll"
    assert "crs_wkt" in da.attrs
    assert da["time"].values == np.datetime64(message.reference_time, "ns")
    assert da["valid_time"].values == np.datetime64(message.valid_time, "ns")
    assert da["step"].values == da["valid_time"].values - da["time"].values
    assert message.level_type in da.coords


def test_missing_values_nan():
    for message in GribReader(str(HERE / "missing_values.grib")):
        da = message.to_xarray()
        np.testing.assert_array_equal(da.values, message.to_numpy_grid().values)
        assert np.isnan(da.values).any()
        break


def test_lambert_is_2d():
    message = first("lambert_small.grib2", "lambert")
    da = message.to_xarray()
    grid = message.to_numpy_grid()
    assert da.dims == ("y", "x")
    assert da["latitude"].dims == da["longitude"].dims == ("y", "x")
    np.testing.assert_array_equal(da["latitude"].values, grid.lat)
    np.testing.assert_array_equal(da.values, grid.values)
    assert "lcc" in grid.crs and "crs_wkt" in da.attrs
    assert da.attrs["GRIB_gridType"] == "lambert"


def test_sel_nearest_matches_with_locations():
    import pyarrow as pa

    lat, lon = 51.5054, 358.3
    reader = GribReader(str(HERE / GFS)).with_locations(pa.table({"lat": [lat], "lon": [lon - 360.0]}))
    for message in reader:
        da = message.to_xarray()
        table = message.get_data_with_locations()
        got = float(da.sel(latitude=lat, longitude=lon - 360.0, method="nearest"))
        assert got == table.column("value")[0].as_py()
        break


def test_concat_along_step():
    steps = []
    for message in GribReader(str(HERE / "ecmwfaifs0h.grib")):
        if message.variable == "2t":
            steps.append(message.to_xarray())
    for message in GribReader(str(HERE / "ecmwfaifs6h.grib")):
        if message.variable == "2t":
            steps.append(message.to_xarray())
    assert len(steps) == 2
    out = xr.concat(steps, dim="step", coords="minimal", compat="override")
    assert out.dims[0] == "step" and out.sizes["step"] == 2
    assert out["step"].values[1] - out["step"].values[0] == np.timedelta64(6, "h")


@NEEDS_ZARR
def test_zarr_regular():
    field = next(iter(ZarrReader(STORES / "era5_like_v2.zarr")))
    da = field.to_xarray()
    grid = field.to_numpy_grid()
    assert da.dims == ("latitude", "longitude")
    np.testing.assert_array_equal(da.values, grid.values)
    assert da.name == field.variable
    assert da.attrs["GRIB_gridType"] == "regular_ll"
    if field.units:
        assert da.attrs["units"] == field.units
    if field.reference_time is not None:
        assert "time" in da.coords


@NEEDS_ZARR
def test_zarr_curvilinear():
    field = next(iter(ZarrReader(STORES / "curvilinear_v2.zarr")))
    da = field.to_xarray()
    assert da.dims == ("y", "x") and da["latitude"].ndim == 2
