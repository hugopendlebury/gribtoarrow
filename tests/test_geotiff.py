"""`to_geotiff()` of GRIB messages and Zarr fields."""

from pathlib import Path

import pytest

from gribtoarrow import GribReader, ZarrReader, _core

np = pytest.importorskip("numpy")
rasterio = pytest.importorskip("rasterio")

HERE = Path(__file__).parent
STORES = HERE / "data" / "zarr" / "stores"
NEEDS_ZARR = pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")
GFS = "gep01.t00z.pgrb2a.0p50.f003"


def first(path, grid_type=None):
    for message in GribReader(str(HERE / path)):
        if grid_type is None or message.get_string_parameter_or_default("gridType") == grid_type:
            return message
    raise AssertionError(f"no {grid_type} message in {path}")


def test_round_trip(tmp_path):
    message = first(GFS)
    grid = message.to_numpy_grid()
    path = tmp_path / "t.tif"
    assert message.to_geotiff(path) is None
    with rasterio.open(path) as src:
        assert src.count == 1 and src.dtypes[0] == "float32"
        np.testing.assert_array_equal(src.read(1), grid.values.astype(np.float32))
        assert src.crs.to_epsg() == 4326
        assert src.xy(0, 0) == pytest.approx((grid.lon[0], grid.lat[0]))
        assert src.descriptions[0] == message.variable
        tags = src.tags(1)
        assert tags["paramId"] == str(message.try_get_key("paramId"))
        assert tags["units"] == message.units
        assert tags["typeOfLevel"] == message.level_type
        assert "dataDate" in tags and "dataTime" in tags and "step" in tags


def test_global_grid_spans_minus_180_to_180(tmp_path):
    message = first(GFS)
    path = tmp_path / "t.tif"
    message.to_geotiff(str(path))
    with rasterio.open(path) as src:
        west, south, east, north = src.bounds
        assert west == pytest.approx(-180.25) and east == pytest.approx(179.75)
        assert north == pytest.approx(90.125) or north == pytest.approx(90.0, abs=0.5)
        assert src.res == pytest.approx((0.5, 0.5))


def test_nodata_value(tmp_path):
    for message in GribReader(str(HERE / "missing_values.grib")):
        path = tmp_path / "m.tif"
        message.to_geotiff(path, nodata=-9999.0, compress="lzw")
        with rasterio.open(path) as src:
            data = src.read(1)
            assert src.nodata == -9999.0 and src.compression.name.lower() == "lzw"
            assert (data == -9999.0).any() and not np.isnan(data).any()
        break


def test_cog_is_tiled(tmp_path):
    message = first(GFS)
    path = tmp_path / "c.tif"
    message.to_geotiff(path, cog=True)
    with rasterio.open(path) as src:
        assert src.profile["tiled"]
        np.testing.assert_array_equal(src.read(1), message.to_numpy_grid().values.astype(np.float32))
        assert src.crs.to_epsg() == 4326


def test_lambert_not_implemented(tmp_path):
    message = first("lambert_small.grib2", "lambert")
    with pytest.raises(NotImplementedError, match="to_geotiff supports regular_ll grids"):
        message.to_geotiff(tmp_path / "x.tif")


def test_uneven_axis_raises(tmp_path):
    from gribtoarrow import _gridio
    from gribtoarrow.grid import Grid

    grid = Grid(np.zeros((2, 3)), np.array([1.0, 0.0]), np.array([0.0, 1.0, 3.0]), "regular_ll")
    with pytest.raises(ValueError, match="evenly spaced"):
        _gridio.to_geotiff(grid, _gridio.FieldMeta("x"), tmp_path / "u.tif", cog=False, compress="deflate", nodata=np.nan)


@NEEDS_ZARR
def test_zarr_regular(tmp_path):
    field = next(iter(ZarrReader(STORES / "era5_like_v2.zarr")))
    grid = field.to_numpy_grid()
    path = tmp_path / "z.tif"
    field.to_geotiff(path)
    with rasterio.open(path) as src:
        np.testing.assert_array_equal(src.read(1), grid.values.astype(np.float32))
        assert src.descriptions[0] == field.variable


@NEEDS_ZARR
def test_zarr_curvilinear_not_implemented(tmp_path):
    field = next(iter(ZarrReader(STORES / "curvilinear_v2.zarr")))
    with pytest.raises(NotImplementedError):
        field.to_geotiff(tmp_path / "z.tif")
