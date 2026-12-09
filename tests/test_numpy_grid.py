"""`to_numpy_grid()` of GRIB messages and Zarr fields: shape, orientation, longitude range, missing values."""

import shutil
import subprocess
from pathlib import Path

import pytest

import gribtoarrow
from gribtoarrow import GribReader, Grid, ZarrReader, _core

np = pytest.importorskip("numpy")

HERE = Path(__file__).parent
STORES = HERE / "data" / "zarr" / "stores"
NEEDS_ZARR = pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")


def first(path, grid_type=None):
    for message in GribReader(str(HERE / path)):
        if grid_type is None or message.get_string_parameter_or_default("gridType") == grid_type:
            return message
    raise AssertionError(f"no {grid_type} message in {path}")


def points(message):
    table = message.get_data(names="legacy")
    return (table.column(name).to_numpy() for name in ("Values", "Latitudes", "Longitudes"))


def test_exported_and_unpacks():
    message = first("gep01.t00z.pgrb2a.0p50.f003")
    grid = message.to_numpy_grid()
    assert isinstance(grid, Grid) and gribtoarrow.Grid is Grid
    values, lat, lon = grid
    assert values is grid.values and lat is grid.lat and lon is grid.lon
    with pytest.raises(AttributeError):
        grid.crs = "x"  # frozen


def test_gfs_regular_ll():
    message = first("gep01.t00z.pgrb2a.0p50.f003")
    grid = message.to_numpy_grid()
    nj, ni = message.get_numeric_parameter_or_default("Nj"), message.get_numeric_parameter_or_default("Ni")
    assert grid.grid_type == "regular_ll"
    assert grid.values.shape == (nj, ni) == (361, 720)
    assert grid.values.dtype == np.float64
    assert grid.lat.shape == (nj,) and grid.lon.shape == (ni,)
    assert np.all(np.diff(grid.lat) < 0)
    assert np.all(np.diff(grid.lon) > 0)
    assert grid.lon.min() == -180.0 and grid.lon.max() < 180.0  # the 0..360 axis was rolled
    assert grid.crs and "longlat" in grid.crs

    values, lat, lon = points(message)
    wanted = np.random.default_rng(0).integers(0, len(values), 200)
    for k in wanted:
        j = int(np.flatnonzero(grid.lat == lat[k])[0])
        i = int(np.flatnonzero(grid.lon == ((lon[k] + 180.0) % 360.0 - 180.0))[0])
        assert grid.values[j, i] == values[k]


def test_missing_values_are_nan():
    for message in GribReader(str(HERE / "missing_values.grib")):
        # get_data() leaves the missing points of the bitmap at missingValue (the nulls are in the extraction paths)
        values = message.get_data(names="legacy").column("Values").to_numpy()
        missing = message.get_double_parameter_or_default("missingValue")
        grid = message.to_numpy_grid()
        assert 0.2 < np.isnan(grid.values).mean() < 0.4
        assert int(np.isnan(grid.values).sum()) == int((values == missing).sum())
        assert not (grid.values == missing).any()
        assert grid.values.shape == (grid.lat.size, grid.lon.size)


def test_lambert_is_2d_and_north_up():
    message = first("lambert_small.grib2", "lambert")
    grid = message.to_numpy_grid()
    assert grid.grid_type == "lambert"
    assert grid.values.shape == grid.lat.shape == grid.lon.shape == (50, 60)
    assert grid.lat[0].mean() > grid.lat[-1].mean()
    assert grid.lon.min() >= -180.0 and grid.lon.max() <= 180.0
    assert grid.crs and "lcc" in grid.crs

    values, lat, lon = points(message)
    triples = set(zip(values.tolist(), np.round(lat, 9).tolist(), np.round((lon + 180.0) % 360.0 - 180.0, 9).tolist()))
    got = zip(
        grid.values.ravel().tolist(),
        np.round(grid.lat.ravel(), 9).tolist(),
        np.round(grid.lon.ravel(), 9).tolist(),
    )
    assert all(t in triples for t in got)
    # +x is east: longitude rises along a row
    assert grid.lon[25, -1] > grid.lon[25, 0]


@pytest.mark.parametrize("grid_type", ["polar_stereographic", "rotated_ll"])
def test_other_2d_grids(grid_type):
    message = first("other_grids_small.grib2", grid_type)
    grid = message.to_numpy_grid()
    assert grid.values.shape == grid.lat.shape == grid.lon.shape
    assert grid.lat.ndim == 2
    assert grid.lat[0].mean() > grid.lat[-1].mean()
    values, lat, lon = points(message)
    assert sorted(grid.values.ravel().tolist()) == sorted(values.tolist())


def test_reduced_grid_raises():
    message = first("other_grids_small.grib2", "reduced_gg")
    with pytest.raises(ValueError, match="to_numpy_grid needs a grid with a 2-D layout, not gridType 'reduced_gg'"):
        message.to_numpy_grid()


def test_scanning_modes_give_the_same_grid(tmp_path):
    source = HERE / "norway.grb"  # jScansPositively=1
    original = next(iter(GribReader(str(source)))).to_numpy_grid()
    assert original.lat[0] > original.lat[-1]
    assert original.values.shape == (21, 49)
    grib_set = shutil.which("grib_set")
    if grib_set is None:
        pytest.skip("grib_set not installed")
    for name, key in (("-j", "swapScanningLat=1"), ("-i", "swapScanningX=1")):
        out = tmp_path / f"{name}.grb"
        subprocess.run([grib_set, "-s", key, str(source), str(out)], check=True)
        message = next(iter(GribReader(str(out))))
        grid = message.to_numpy_grid()
        np.testing.assert_array_equal(grid.values, original.values)
        np.testing.assert_allclose(grid.lat, original.lat, atol=1e-9)
        np.testing.assert_allclose(grid.lon, original.lon, atol=1e-9)
    if name == "-i":
        assert message.get_numeric_parameter_or_default("iScansNegatively") == 1


def test_jscans_positively_zero_fixture():
    # missing_values.grib is scanned -j (north first): row 0 is already the north
    grid = first("missing_values.grib").to_numpy_grid()
    assert grid.lat[0] > grid.lat[-1] and grid.lon[0] < grid.lon[-1]


def test_helpers_roll_and_keep_antimeridian_continuous():
    from gribtoarrow import grid as g

    lon = np.arange(0.0, 360.0, 90.0)
    values = np.arange(4.0).reshape(1, 4)
    v, _, x = g.regular(values, np.array([1.0]), lon)
    assert x.tolist() == [-180.0, -90.0, 0.0, 90.0]
    assert v.tolist() == [[2.0, 3.0, 0.0, 1.0]]
    # a regional grid across the antimeridian is not split
    v, _, x = g.regular(np.arange(3.0).reshape(1, 3), np.array([1.0]), np.array([170.0, 180.0, -170.0]))
    assert x.tolist() == [170.0, 180.0, 190.0] and v.tolist() == [[0.0, 1.0, 2.0]]
    # a descending axis is flipped, 0..360 regional goes to -180..180
    v, _, x = g.regular(np.arange(3.0).reshape(1, 3), np.array([1.0]), np.array([250.0, 240.0, 230.0]))
    assert x.tolist() == [-130.0, -120.0, -110.0] and v.tolist() == [[2.0, 1.0, 0.0]]


@NEEDS_ZARR
@pytest.mark.parametrize("stem", ["era5_like_v2", "wb2_like_lonlat_v2", "pm180_v3"])
def test_zarr_regular(stem):
    field = next(iter(ZarrReader(STORES / f"{stem}.zarr")))
    grid = field.to_numpy_grid()
    table = field.get_data(names="legacy")
    assert grid.lat.ndim == grid.lon.ndim == 1
    assert grid.values.shape == (grid.lat.size, grid.lon.size)
    assert np.all(np.diff(grid.lat) < 0) and np.all(np.diff(grid.lon) > 0)
    assert grid.lon.min() >= -180.0 and grid.lon.max() < 180.0
    values = table.column("Values").to_numpy()
    lat = table.column("Latitudes").to_numpy()
    lon = table.column("Longitudes").to_numpy()
    assert int(np.isnan(grid.values).sum()) == int(np.isnan(values).sum())
    for k in np.random.default_rng(1).integers(0, len(values), 100):
        j = int(np.flatnonzero(grid.lat == lat[k])[0])
        i = int(np.flatnonzero(np.isclose(grid.lon, (lon[k] + 180.0) % 360.0 - 180.0))[0])
        np.testing.assert_array_equal(grid.values[j, i], values[k])


@NEEDS_ZARR
def test_zarr_curvilinear_and_field_with_other_dims_selected():
    field = next(iter(ZarrReader(STORES / "curvilinear_v2.zarr")))
    grid = field.to_numpy_grid()
    assert grid.lat.ndim == 2 and grid.values.shape == grid.lat.shape == grid.lon.shape
    assert grid.lat[0].mean() > grid.lat[-1].mean()
    assert grid.crs is None
    values = field.get_data(names="legacy").column("Values").to_numpy()
    assert sorted(grid.values.ravel()[~np.isnan(grid.values.ravel())]) == sorted(values[~np.isnan(values)])


@pytest.mark.parametrize("wrapped", [False, True])
def test_regional_grid_across_the_antimeridian(wrapped):
    """A 170..190 grid gives the same continuous axis whether its longitudes come as 0..360 or already wrapped."""
    from gribtoarrow import grid as _grid

    lat_axis = np.array([10.0, 5.0, 0.0])
    lon_axis = np.arange(170.0, 195.0, 5.0)
    lon, lat = np.meshgrid(lon_axis, lat_axis)
    values = lon * 100 + lat
    if wrapped:
        lon = (lon + 180.0) % 360.0 - 180.0
    order = np.random.default_rng(0).permutation(values.size)  # any scanning order
    v, la, lo = _grid.from_points(values.ravel()[order], lat.ravel()[order], lon.ravel()[order], (3, 5), "regular_ll")
    np.testing.assert_array_equal(lo, lon_axis)
    np.testing.assert_array_equal(la, lat_axis)
    np.testing.assert_array_equal(v, lon_axis * 100 + lat_axis[:, None])


def test_projected_longitude_180_follows_the_half_open_rule():
    from gribtoarrow import grid as _grid

    lat = np.array([[1.0, 1.0], [0.0, 0.0]])
    lon = np.array([[179.5, 180.0], [179.5, 180.0]])
    _, _, lo = _grid.oriented(np.zeros((2, 2)), lat, lon, flip_rows=False, flip_columns=False)
    assert lo[0, 0] == 179.5 and lo[0, 1] == -180.0
