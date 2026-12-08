"""`gribtoarrow.normalise_lonlat` and its use by with_locations / shapes. No numpy needed."""

import json
import math
from pathlib import Path

import pyarrow as pa
import pytest

import gribtoarrow
from gribtoarrow import GribReader, ZarrReader, _core, normalise_lonlat, shapes

TESTS = Path(__file__).resolve().parent
GEFS = TESTS / "gep01.t00z.pgrb2a.0p50.f003"  # longitudes 0..359.5
ECMWF = TESTS / "ecmwfaifs0h.grib"  # longitudes -180..179.75
ERA5 = TESTS / "data" / "zarr" / "stores" / "era5_like_v2.zarr"  # 0..355
PM180 = TESTS / "data" / "zarr" / "stores" / "pm180_v3.zarr"  # -180..175
zarr = pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")


def lon_of(values, **kwargs):
    return normalise_lonlat([0.0] * len(values), values, **kwargs)[1].to_pylist()


def test_is_public():
    assert gribtoarrow.normalise_lonlat is normalise_lonlat
    assert "normalise_lonlat" in gribtoarrow.__all__


@pytest.mark.parametrize(
    ("given", "expected"),
    [
        (0.0, 0.0),
        (-0.13, -0.13),
        (359.87, -0.13),
        (179.999, 179.999),
        (180.0, -180.0),  # half open: the antimeridian is -180
        (-180.0, -180.0),
        (540.0, -180.0),
        (-540.0, -180.0),
        (360.0, 0.0),
        (-360.0, 0.0),
        (190.0, -170.0),
        (-190.0, 170.0),
        (720.5, 0.5),
    ],
)
def test_default_range_is_minus_180_to_180(given, expected):
    (out,) = lon_of([given])
    assert out == pytest.approx(expected, abs=1e-9)
    assert -180.0 <= out < 180.0


@pytest.mark.parametrize(
    ("given", "expected"),
    [
        (0.0, 0.0),
        (359.87, 359.87),
        (-0.13, 359.87),
        (360.0, 0.0),  # half open: 360 is 0
        (-360.0, 0.0),
        (180.0, 180.0),
        (-180.0, 180.0),
        (-90.0, 270.0),
        (725.0, 5.0),
    ],
)
def test_range_0_to_360(given, expected):
    (out,) = lon_of([given], lon_range="0..360")
    assert out == pytest.approx(expected, abs=1e-9)
    assert 0.0 <= out < 360.0


def test_values_inside_the_range_are_untouched():
    values = [-179.99999999, -0.13, 0.1, 123.456789012345, 179.99999999999997]
    assert lon_of(values) == values
    assert lon_of([0.0, 255.01, 359.99999999999994], lon_range="0..360") == [0.0, 255.01, 359.99999999999994]


def test_tiny_negative_never_reaches_the_upper_bound():
    (out,) = lon_of([-1e-20], lon_range="0..360")
    assert 0.0 <= out < 360.0
    (out,) = lon_of([-180.0 - 1e-14])
    assert -180.0 <= out < 180.0


def test_same_point_in_both_ranges():
    longitudes = [-0.13, 359.87, 255.01, -104.99, 180.0, -180.0, 0.0, 360.0, 721.0]
    wrapped = lon_of(longitudes)
    other = lon_of(longitudes, lon_range="0..360")
    for a, b in zip(wrapped, other, strict=True):
        assert (a - b) % 360.0 == pytest.approx(0.0, abs=1e-9) or (a - b) % 360.0 == pytest.approx(360.0, abs=1e-9)


def test_latitude_in_range_is_kept():
    lat, _ = normalise_lonlat([-90.0, 0.0, 90.0, 45.5], [0.0] * 4)
    assert lat.to_pylist() == [-90.0, 0.0, 90.0, 45.5]


def test_invalid_latitude_raises_by_default():
    with pytest.raises(ValueError, match=r"2 values outside \[-90, 90\].*first is 91\.5"):
        normalise_lonlat([10.0, 91.5, -100.0], [0.0, 1.0, 2.0])
    with pytest.raises(ValueError, match="1 value outside"):
        normalise_lonlat([90.0000001], [0.0], invalid_lat="raise")


def test_invalid_latitude_clamp():
    lat, lon = normalise_lonlat([91.5, -100.0, 10.0, 90.0], [1.0, 2.0, 3.0, 4.0], invalid_lat="clamp")
    assert lat.to_pylist() == [90.0, -90.0, 10.0, 90.0]
    assert lon.to_pylist() == [1.0, 2.0, 3.0, 4.0]


def test_invalid_latitude_null():
    lat, lon = normalise_lonlat([91.5, -100.0, 10.0], [1.0, 2.0, 3.0], invalid_lat="null")
    assert lat.to_pylist() == [None, None, 10.0]
    assert lon.to_pylist() == [1.0, 2.0, 3.0]


@pytest.mark.parametrize("policy", ["raise", "clamp", "null"])
def test_null_and_nan_stay(policy):
    lat, lon = normalise_lonlat(
        [None, math.nan, 10.0, 10.0, math.nan], [10.0, 10.0, None, math.nan, None], invalid_lat=policy
    )
    assert lat.type == lon.type == pa.float64()
    assert lat.to_pylist()[0] is None
    assert math.isnan(lat.to_pylist()[1])
    assert lat.to_pylist()[2:4] == [10.0, 10.0]
    assert math.isnan(lat.to_pylist()[4])
    assert lon.to_pylist()[0] == 10.0
    assert lon.to_pylist()[2] is None
    assert math.isnan(lon.to_pylist()[3])
    assert lon.to_pylist()[4] is None


def test_null_and_nan_longitude_in_each_range():
    for lon_range in ("-180..180", "0..360"):
        out = lon_of([None, math.nan, 200.0], lon_range=lon_range)
        assert out[0] is None
        assert math.isnan(out[1])
        assert out[2] is not None


def test_infinite_longitude_becomes_nan():
    out = lon_of([math.inf, -math.inf])
    assert all(math.isnan(v) for v in out)


def test_integer_float32_and_string_inputs():
    lat, lon = normalise_lonlat([51, -33], [190, 359])
    assert lat.type == lon.type == pa.float64()
    assert (lat.to_pylist(), lon.to_pylist()) == ([51.0, -33.0], [-170.0, -1.0])

    lat, lon = normalise_lonlat(pa.array([51.5], pa.float32()), pa.array([-0.5], pa.float32()))
    assert lat.type == lon.type == pa.float64()
    assert (lat.to_pylist(), lon.to_pylist()) == ([51.5], [-0.5])

    lat, lon = normalise_lonlat(["51.5", "0", None], ["359.5", "180", None])
    assert lat.type == lon.type == pa.float64()
    assert lat.to_pylist() == [51.5, 0.0, None]
    assert lon.to_pylist() == [-0.5, -180.0, None]

    lat, lon = normalise_lonlat(pa.array([1, 2], pa.int8()), pa.array(["10", "20"], pa.large_string()))
    assert lon.to_pylist() == [10.0, 20.0]


def test_string_that_is_not_a_number_raises():
    with pytest.raises(ValueError, match="lon.*not a number"):
        normalise_lonlat([1.0], ["east"])
    with pytest.raises(ValueError, match="lat.*not a number"):
        normalise_lonlat(["north"], [1.0])


def test_non_numeric_types_raise():
    with pytest.raises(TypeError):
        normalise_lonlat([[1]], [1.0])
    with pytest.raises(TypeError):
        normalise_lonlat(5.0, 5.0)


def test_chunked_and_array_inputs():
    lat = pa.chunked_array([[10.0], [20.0, 30.0]])
    lon = pa.chunked_array([[190.0, 200.0], [-190.0]])
    out_lat, out_lon = normalise_lonlat(lat, lon)
    assert isinstance(out_lat, pa.ChunkedArray)
    assert out_lat.to_pylist() == [10.0, 20.0, 30.0]
    assert out_lon.to_pylist() == pytest.approx([-170.0, -160.0, 170.0])
    out_lat, out_lon = normalise_lonlat(pa.array([1.0]), pa.array([181.0]))
    assert isinstance(out_lat, pa.Array)
    assert out_lon.to_pylist() == [-179.0]
    empty = normalise_lonlat([], [])
    assert len(empty[0]) == len(empty[1]) == 0


def test_bad_arguments():
    with pytest.raises(ValueError, match="same length"):
        normalise_lonlat([1.0, 2.0], [1.0])
    with pytest.raises(ValueError, match="lon_range"):
        normalise_lonlat([1.0], [1.0], lon_range="0..180")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="invalid_lat"):
        normalise_lonlat([1.0], [1.0], invalid_lat="drop")  # type: ignore[arg-type]


# ---------------------------------------------------------------------------------------------------------------
# with_locations


def located(reader, lats, lons):
    return reader.with_locations(pa.table({"lat": lats, "lon": lons})).to_table()


@pytest.mark.parametrize(("path", "grid_lon"), [(GEFS, 0.0), (ECMWF, -0.0)])
def test_minus_0_13_and_359_87_pick_the_same_grid_point(path, grid_lon):
    """On a 0..360 file (GEFS) and a -180..180 file (ECMWF) alike."""
    out = located(GribReader(path), [51.5, 51.5, 51.5], [-0.13, 359.87, 719.87])
    by_lon = {}
    for row in out.to_pylist():
        by_lon.setdefault(row["lon"], []).append((row["nearestlatitude"], row["nearestlongitude"], row["value"]))
    assert set(by_lon) == {-0.13, 359.87, 719.87}  # the lon you passed is returned as given
    assert by_lon[-0.13] == by_lon[359.87] == by_lon[719.87]
    assert abs(by_lon[-0.13][0][1] - grid_lon) < 0.5


@pytest.mark.parametrize("path", [GEFS, ECMWF])
def test_every_equivalent_longitude_gives_the_same_row(path):
    base = [-179.9, -90.0, -0.13, 0.0, 0.01, 90.0, 179.875, 179.99, 180.0, -180.0]
    reader_values = {}
    for shift in (0.0, 360.0, -360.0):
        lons = [v + shift for v in base]
        out = located(GribReader(path), [12.3] * len(base), lons)
        reader_values[shift] = [(r["nearestlatitude"], r["nearestlongitude"], r["value"]) for r in out.to_pylist()]
    assert reader_values[0.0] == reader_values[360.0] == reader_values[-360.0]
    assert len(reader_values[0.0]) > 0  # one row per location in each message


@zarr
@pytest.mark.parametrize("store", [ERA5, PM180])
def test_zarr_minus_0_13_and_359_87_pick_the_same_grid_point(store):
    out = located(ZarrReader(store), [51.5, 51.5], [-0.13, 359.87]).to_pylist()
    assert out
    rows = {}
    for r in out:
        rows.setdefault(r["lon"], []).append(r)
    assert set(rows) == {-0.13, 359.87}
    for a, b in zip(rows[-0.13], rows[359.87], strict=True):
        assert (a["nearestlatitude"], a["nearestlongitude"], a["value"]) == (
            b["nearestlatitude"],
            b["nearestlongitude"],
            b["value"],
        )


def test_pass_through_columns_are_not_normalised():
    locations = pa.table({"name": ["a", "b"], "lat": [51.5, 51.5], "lon": [359.87, 180.0]})
    out = GribReader(GEFS).with_locations(locations).to_table()
    assert out.schema.field("lat").type == pa.float64()
    assert set(out["lon"].to_pylist()) == {359.87, 180.0}
    assert set(out["name"].to_pylist()) == {"a", "b"}


def test_string_and_integer_location_columns_are_accepted():
    out = located(GribReader(GEFS), ["51", "52"], ["359", "-1"])
    assert out.num_rows > 0
    out = located(GribReader(GEFS), [51, 52], [359, -1])
    assert out.num_rows > 0


def test_invalid_latitude_in_locations_is_dropped_by_default():
    """A latitude outside [-90, 90] finds no grid point, like a location outside the grid (no error)."""
    out = located(GribReader(GEFS), [50.0, 91.0, -95.0], [0.0, 1.0, 2.0])
    assert out.num_rows > 0
    assert set(out["lat"].to_pylist()) == {50.0}


def test_invalid_latitude_in_locations_raises_naming_the_column_on_request():
    reader = GribReader(GEFS)
    with pytest.raises(ValueError, match=r"column 'lat'.*2 values outside \[-90, 90\].*91\.0"):
        reader.with_locations(pa.table({"lat": [50.0, 91.0, -95.0], "lon": [0.0, 1.0, 2.0]}), invalid_lat="raise")


def test_invalid_latitude_in_locations_is_clamped_on_request():
    locations = pa.table({"lat": [91.0, 90.0], "lon": [10.0, 10.0]})
    out = GribReader(GEFS).with_locations(locations, invalid_lat="clamp").to_table()
    rows = {}
    for r in out.to_pylist():
        rows.setdefault(r["lat"], []).append((r["nearestlatitude"], r["nearestlongitude"], r["value"]))
    assert set(rows) == {91.0, 90.0}  # the lat column keeps the value you passed
    assert rows[91.0] == rows[90.0]  # looked up at the pole


def test_invalid_lat_option_is_checked():
    with pytest.raises(ValueError, match="invalid_lat must be 'drop', 'raise' or 'clamp'"):
        GribReader(GEFS).with_locations(pa.table({"lat": [1.0], "lon": [1.0]}), invalid_lat="null")  # type: ignore[arg-type]


@zarr
def test_invalid_latitude_in_locations_for_zarr():
    locations = pa.table({"lat": [1.0, -95.0], "lon": [1.0, 0.0]})
    out = ZarrReader(ERA5).with_locations(locations).to_table()
    assert set(out["lat"].to_pylist()) == {1.0}
    with pytest.raises(ValueError, match=r"column 'lat'.*outside"):
        ZarrReader(ERA5).with_locations(locations, invalid_lat="raise")
    with pytest.raises(ValueError, match=r"column 'lat'.*outside"):
        ZarrReader(ERA5).extract_points(locations, invalid_lat="raise")
    assert ZarrReader(ERA5).extract_points(locations).equals(out)


def test_nan_and_null_locations_are_not_rejected():
    out = located(GribReader(GEFS), [51.5, math.nan, None], [0.0, 0.0, 1.0])
    assert set(out["lat"].to_pylist()) == {51.5}


# ---------------------------------------------------------------------------------------------------------------
# shapes


def test_shape_representative_points_wrap_into_minus_180_to_180():
    document = {
        "type": "FeatureCollection",
        "features": [
            {"type": "Feature", "properties": {},
             "geometry": {"type": "Polygon", "coordinates": [[[359, 10], [361, 10], [361, 12], [359, 12], [359, 10]]]}},
        ],
    }
    shape_set = shapes.read(json.dumps(document))
    lats, lons = shapes.representative_points(shape_set)
    assert -180.0 <= lons[0] < 180.0
    assert lons[0] == pytest.approx(-0.4, abs=1.0)  # the vertex mean of the closed ring, wrapped
    assert lats[0] == pytest.approx(11.0, abs=1.0)
