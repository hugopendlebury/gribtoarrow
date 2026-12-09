"""Wind speed and direction from u / v (`gribtoarrow.wind`): the maths, GRIB whole fields, locations and shapes,
ensembles, Zarr, tables as input and the errors."""

import math
import random
import shutil
from pathlib import Path

import pyarrow as pa
import pytest

import gribtoarrow
from gribtoarrow import (
    GribMessage,
    GribReader,
    ZarrReader,
    _core,
    rotate_wind,
    wind,
    wind_fields,
    wind_from_components,
)

TESTS = Path(__file__).resolve().parent
MEPS = TESTS / "meps_weatherapi_sorlandet.grb"
NORWAY = TESTS / "norway.grb"
GEFS = TESTS / "gep01.t00z.pgrb2a.0p50.f003"
ERA5 = TESTS / "data" / "zarr" / "stores" / "era5_like_v2.zarr"


def hypot(us, vs):
    """hypot of two lists, None where either is None (pure Python: the wheel tests have no numpy)."""
    return [
        None if x is None or y is None else math.hypot(x, y) for x, y in zip(us, vs)
    ]


def assert_close(got, want):
    got, want = list(got), list(want)
    assert len(got) == len(want)
    for a, b in zip(got, want):
        if a is None or b is None or math.isnan(a) or math.isnan(b):
            assert (a is None or math.isnan(a)) and (b is None or math.isnan(b)), (a, b)
        else:
            assert a == pytest.approx(b), (a, b)


def reference(u, v):
    speed = math.hypot(u, v)
    return speed, 0.0 if speed == 0 else (270 - math.degrees(math.atan2(v, u))) % 360


@pytest.mark.parametrize(
    ("u", "v", "direction"),
    [
        (0, -5, 0),
        (-5, 0, 90),
        (0, 5, 180),
        (5, 0, 270),
        (-5, -5, 45),
        (5, -5, 315),
        (-5, 5, 135),
        (5, 5, 225),
    ],
)
def test_direction_is_where_the_wind_comes_from(u, v, direction):
    speed, got = wind_from_components([float(u)], [float(v)])
    assert got[0].as_py() == pytest.approx(direction)
    assert speed[0].as_py() == pytest.approx(math.hypot(u, v))


def test_speed_calm_and_nulls():
    speed, direction = wind_from_components(
        [3.0, 0.0, -0.0, None, 1.0, 1e-300], [4.0, 0.0, -0.0, 1.0, None, -1e-300]
    )
    assert speed.to_pylist()[:3] == [5.0, 0.0, 0.0]
    assert direction.to_pylist()[1:3] == [0.0, 0.0]
    assert speed.to_pylist()[3:5] == [None, None]
    assert direction.to_pylist()[3:5] == [None, None]
    assert all(0 <= d < 360 for d in direction.drop_null().to_pylist())


def test_random_components_match_the_formula():
    rng = random.Random(1)
    u = [rng.gauss(0, 10) for _ in range(500)]
    v = [rng.gauss(0, 10) for _ in range(500)]
    speed, direction = wind_from_components(
        pa.chunked_array([u[:100], u[100:]]), pa.array(v)
    )
    for s, d, x, y in zip(speed.to_pylist(), direction.to_pylist(), u, v):
        want = reference(x, y)
        assert s == pytest.approx(want[0])
        assert d == pytest.approx(want[1], abs=1e-9)


def raw(path, variable):
    return [
        m.get_data()["Values"].to_pylist()
        for m in GribReader(path)
        if m.get_short_name() == variable
    ]


def test_grib_whole_field_meps():
    reader = GribReader(MEPS)
    out = wind(reader)
    us, vs = raw(MEPS, "10u"), raw(MEPS, "10v")
    assert len(us) == 67
    assert out.num_rows == sum(len(x) for x in us)
    assert "message_id" not in out.column_names and "shortName" not in out.column_names
    assert out.column_names[-2:] == ["wind_speed", "wind_direction"]
    assert out["wind_speed"].type == pa.float64()
    assert_close(
        out["wind_speed"].to_pylist(),
        hypot([x for f in us for x in f], [y for f in vs for y in f]),
    )
    assert len(set(out["datetime"].to_pylist())) == 67
    assert out["member"].null_count == out.num_rows
    d = out["wind_direction"].drop_null().to_pylist()
    assert min(d) >= 0 and max(d) < 360


def test_keep_components():
    out = wind(GribReader(NORWAY).where(step=0), keep_components=True)
    assert {"u", "v", "wind_speed"} <= set(out.column_names)
    assert_close(
        out["wind_speed"].to_pylist(), hypot(out["u"].to_pylist(), out["v"].to_pylist())
    )


def test_reader_is_not_modified():
    reader = GribReader(GEFS).with_repeatable_iterator()
    wind(reader)
    wind(reader, "u", "v")
    assert len(list(reader)) == len(list(GribReader(GEFS)))


def test_gefs_surface_and_isobaric():
    reader = GribReader(GEFS).with_repeatable_iterator()
    surface = wind(reader)
    assert surface.num_rows == len(raw(GEFS, "10u")[0])
    assert set(surface["member"].to_pylist()) == {1}
    assert set(surface["typeOfLevel"].to_pylist()) == {"heightAboveGround"}
    levels = wind(reader, "u", "v", keep_components=True)
    us = [m for m in GribReader(GEFS) if m.get_short_name() == "u"]
    assert levels.num_rows == sum(m.get_data().num_rows for m in us)
    assert len(set(levels["level"].to_pylist())) == 12
    assert set(levels["typeOfLevel"].to_pylist()) == {"isobaricInhPa"}
    first = levels.slice(0, us[0].get_data().num_rows)
    assert first["u"].to_pylist() == us[0].get_data()["Values"].to_pylist()
    assert_close(
        first["wind_speed"].to_pylist(),
        hypot(first["u"].to_pylist(), first["v"].to_pylist()),
    )


def test_where_on_a_reader_narrows_the_levels():
    out = wind(GribReader(GEFS).where(level=500), "u", "v")
    assert set(out["level"].to_pylist()) == {500}


# the second point is 1.5 km from the nearest grid point: with max_distance=0.5 its distance and value are null
LOCATIONS = pa.table({"lat": [58.0, 58.013, 58.3], "lon": [7.5, 7.513, 8.2]})


def test_with_locations():
    out = wind(
        GribReader(NORWAY).with_locations(LOCATIONS, max_distance=0.5),
        keep_components=True,
    )
    table = GribReader(NORWAY).with_locations(LOCATIONS, max_distance=0.5).to_table()
    names = set(table["shortName"].to_pylist())
    assert {"10u", "10v"} <= names
    assert (
        out.num_rows
        == table.filter(
            pa.compute.equal(table["shortName"].cast(pa.string()), "10u")
        ).num_rows
    )
    assert {"surrogate_key", "lat", "lon", "distance", "member"} <= set(
        out.column_names
    )
    assert (
        out["distance"].null_count > 0
    )  # a location beyond max_distance keeps its row
    assert out["wind_speed"].null_count == out["u"].null_count > 0
    ok = out.filter(pa.compute.is_valid(out["u"]))
    assert_close(
        ok["wind_speed"].to_pylist(), hypot(ok["u"].to_pylist(), ok["v"].to_pylist())
    )


def test_with_shapes():
    box = {
        "type": "Polygon",
        "coordinates": [
            [[7.2, 58.0], [8.4, 58.0], [8.4, 58.5], [7.2, 58.5], [7.2, 58.0]]
        ],
    }
    reader = GribReader(NORWAY).with_shapes({"a": box}).with_repeatable_iterator()
    out = wind(reader)
    assert out.num_rows > 0
    assert {"shape_id", "shape", "latitude", "longitude"} <= set(out.column_names)
    assert out.num_rows % len({*out["datetime"].to_pylist(), *[]}) == 0
    msg = next(m for m in reader if m.get_short_name() == "10u")
    assert (
        out.slice(0, msg.get_data_in_shapes().num_rows)["latitude"].to_pylist()
        == msg.get_data_in_shapes()["latitude"].to_pylist()
    )


def test_table_input():
    table = GribReader(NORWAY).where(variable=["10u", "10v"]).to_table()
    from_reader = wind(GribReader(NORWAY))
    assert wind(table).equals(from_reader.drop_columns(["member"]))

    def located():
        return GribReader(NORWAY).with_locations(LOCATIONS, max_distance=0.5)

    got = wind(located().to_table())
    assert got.equals(wind(located()).drop_columns(["member"]))
    with pytest.raises(ValueError):
        wind(table.slice(0, 5))  # a cut field has no partner


def test_table_rows_are_checked_against_the_other_columns():
    table = GribReader(NORWAY).where(variable=["10u", "10v"], step=0).to_table()
    lat = table["Latitudes"].to_pylist()
    lat[-1] += 1.0  # the last point of the v field moves
    broken = table.set_column(
        table.column_names.index("Latitudes"), "Latitudes", pa.array(lat)
    )
    with pytest.raises(ValueError, match="not on the same points"):
        wind(broken)


def test_missing_component():
    with pytest.raises(ValueError, match="10u at .* has no nosuch"):
        wind(GribReader(NORWAY), "10u", "nosuch")
    with pytest.raises(ValueError, match="no 'nosuch' or 'nosuch2'"):
        wind(GribReader(NORWAY), "nosuch", "nosuch2")


def test_unpaired_field():
    table = GribReader(NORWAY).where(variable=["10u", "10v"]).to_table()
    v_first = table.filter(
        pa.compute.equal(table["shortName"].cast(pa.string()), "10v")
    )["message_id"][0].as_py()
    broken = table.filter(pa.compute.not_equal(table["message_id"], v_first))
    assert table.num_rows > broken.num_rows
    with pytest.raises(ValueError, match="no '10v' field"):
        wind(broken)


def test_ambiguous_ensemble_without_member_column():
    table = GribReader(NORWAY).where(variable=["10u", "10v"], step=0).to_table()
    both = pa.concat_tables(
        [
            table,
            table.set_column(
                0, "message_id", pa.compute.add(table["message_id"], 1000)
            ),
        ]
    )
    with pytest.raises(ValueError, match="ambiguous"):
        wind(both)


def flag_grid_relative(monkeypatch, only=None, **keys):
    """Makes the messages report uvRelativeToGrid=1 and the given keys (only those of the variable `only`)."""
    original = GribMessage.try_get_key

    def patched(self, name):
        if only is not None and self.variable != only:
            return original(self, name)
        if name == "uvRelativeToGrid":
            return 1
        if name in keys:
            return keys[name]
        return original(self, name)

    monkeypatch.setattr(GribMessage, "try_get_key", patched)


def test_grid_relative_wind_on_an_unsupported_grid_raises(monkeypatch):
    flag_grid_relative(monkeypatch, gridType="lambert_azimuthal_equal_area")
    with pytest.raises(
        ValueError, match=r"10u.*grid-relative.*lambert_azimuthal_equal_area"
    ):
        wind(GribReader(NORWAY))


def test_grid_relative_wind_with_a_missing_key_raises(monkeypatch):
    flag_grid_relative(monkeypatch, gridType="lambert")
    with pytest.raises(ValueError, match="LoVInDegrees"):
        wind(GribReader(NORWAY))


def test_mismatched_u_and_v_rotations_raise(monkeypatch):
    flag_grid_relative(
        monkeypatch,
        only="10v",
        gridType="polar_stereographic",
        orientationOfTheGridInDegrees=0.0,
        projectionCentreFlag=0,
    )
    with pytest.raises(ValueError, match="u is earth-relative but v is grid-relative"):
        wind(GribReader(NORWAY))


def test_grid_relative_flag_on_a_lat_lon_grid_is_fine(monkeypatch):
    original = GribMessage.try_get_key
    monkeypatch.setattr(
        GribMessage,
        "try_get_key",
        lambda self, name: 1 if name == "uvRelativeToGrid" else original(self, name),
    )
    assert wind(GribReader(NORWAY).where(step=0)).num_rows > 0


def test_bad_source():
    with pytest.raises(TypeError):
        wind(42)
    with pytest.raises(ValueError, match="different"):
        wind(GribReader(NORWAY), "10u", "10u")
    assert gribtoarrow.wind is wind


@pytest.mark.skipif(
    not hasattr(_core, "ZarrArray"), reason="built without Zarr support"
)
def test_zarr(tmp_path):
    store = tmp_path / "wind.zarr"
    shutil.copytree(ERA5, store)
    for name in ("10m_u_component_of_wind", "10m_v_component_of_wind"):
        shutil.copytree(store / "2m_temperature", store / name)
    (store / ".zmetadata").unlink()
    reader = ZarrReader(store)
    names = ("10m_u_component_of_wind", "10m_v_component_of_wind")
    out = wind(reader, *names, keep_components=True)
    grid = 37 * 72
    assert out.num_rows == 2 * grid  # two times
    assert len(set(out["datetime"].to_pylist())) == 2
    # u and v hold the same data here, so the wind blows from the south west or north east
    assert_close(
        out["wind_speed"].to_pylist(), hypot(out["u"].to_pylist(), out["v"].to_pylist())
    )
    d = out["wind_direction"].drop_null().to_pylist()
    assert set(round(x, 6) for x in d) <= {225.0, 45.0, 0.0}
    assert out["Latitudes"].null_count == 0
    again = wind(ZarrReader(store).to_table(), *names)
    assert again.equals(out.drop_columns(["member", "u", "v"]))
    located = wind(
        ZarrReader(store).with_locations(
            pa.table({"lat": [10.0, 20.0], "lon": [30.0, 40.0]})
        ),
        *names,
    )
    assert located.num_rows == 4
    assert {"lat", "lon"} <= set(located.column_names)


def test_wind_fields_yields_one_table_per_pair():
    tables = list(wind_fields(GribReader(MEPS)))
    assert len(tables) == 67
    assert len({t.num_rows for t in tables}) == 1
    assert pa.concat_tables(tables).equals(wind(GribReader(MEPS)))
    gefs = list(wind_fields(GribReader(GEFS), "u", "v"))
    assert len(gefs) == 12
    assert pa.concat_tables(gefs).equals(wind(GribReader(GEFS), "u", "v"))


def test_wind_fields_unmatched_and_duplicates():
    # u and v of the same name collide with nothing, but a u without v is reported at the end
    with pytest.raises(ValueError, match="10u at .* has no nosuch") as err:
        list(wind_fields(GribReader(NORWAY), "10u", "nosuch"))
    assert "fields without a partner" in str(err.value)
    with pytest.raises(ValueError, match="no 'nosuch' or 'nosuch2'"):
        list(wind_fields(GribReader(NORWAY), "nosuch", "nosuch2"))


def test_wind_fields_duplicate_component(monkeypatch):
    # two u fields with the same key before the partner arrives
    monkeypatch.setattr(GribMessage, "grid_id", property(lambda self: 0), raising=False)
    monkeypatch.setattr(GribMessage, "step", property(lambda self: 0), raising=False)
    monkeypatch.setattr(
        GribMessage, "valid_time", property(lambda self: None), raising=False
    )
    with pytest.raises(ValueError, match="ambiguous"):
        list(wind_fields(GribReader(MEPS), "10u", "nosuch"))


# ---------------------------------------------------------------------------------------------------------------
# Rotation of grid-relative winds. The reference is a finite difference of the forward map of each projection,
# independent of the closed forms in gribtoarrow: move the point 1e-5 degrees north, see where the move goes on
# the grid (dx, dy), and the angle clockwise from true north to the grid's +y axis is atan2(-dx, dy). For a
# Lambert grid in the northern hemisphere and a point east of LoV, true north points up and to the left of the
# grid (the meridians converge towards the pole), so +y is clockwise of north: a > 0.
# ---------------------------------------------------------------------------------------------------------------


def wrap180(x):
    return x - 360.0 * math.floor((x + 180.0) / 360.0)


def lambert_cone(lat1, lat2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    if lat1 == lat2:
        return math.sin(p1)
    return math.log(math.cos(p1) / math.cos(p2)) / math.log(
        math.tan(math.pi / 4 + p2 / 2) / math.tan(math.pi / 4 + p1 / 2)
    )


def forward_lambert(lov, lat1, lat2):
    n = lambert_cone(lat1, lat2)
    p1 = math.radians(lat1)
    f = math.cos(p1) * math.tan(math.pi / 4 + p1 / 2) ** n / n

    def xy(lat, lon):
        rho = f / math.tan(math.pi / 4 + math.radians(lat) / 2) ** n
        theta = n * math.radians(wrap180(lon - lov))
        return rho * math.sin(theta), -rho * math.cos(theta)

    return xy


def forward_polar(orientation, south):
    def xy(lat, lon):
        d = math.radians(wrap180(lon - orientation))
        phi = math.radians(lat)
        if south:
            rho = 2 * math.tan(math.pi / 4 + phi / 2)
            return rho * math.sin(d), rho * math.cos(d)
        rho = 2 * math.tan(math.pi / 4 - phi / 2)
        return rho * math.sin(d), -rho * math.cos(d)

    return xy


def forward_rotated(lat_south, lon_south):
    def unit(lat, lon):
        p, lm = math.radians(lat), math.radians(lon)
        return (math.cos(p) * math.cos(lm), math.cos(p) * math.sin(lm), math.sin(p))

    def cross(a, b):
        return (
            a[1] * b[2] - a[2] * b[1],
            a[2] * b[0] - a[0] * b[2],
            a[0] * b[1] - a[1] * b[0],
        )

    def dot(a, b):
        return sum(x * y for x, y in zip(a, b))

    north = unit(-lat_south, lon_south + 180.0)
    e1 = cross((0.0, 0.0, 1.0), north)
    norm = math.sqrt(dot(e1, e1))
    e1 = tuple(x / norm for x in e1)
    e2 = cross(north, e1)

    def xy(lat, lon):
        point = unit(lat, lon)
        lat_r = math.asin(max(-1.0, min(1.0, dot(point, north))))
        lon_r = math.atan2(dot(point, e2), dot(point, e1))
        return lon_r, lat_r

    # the grid is regular in (lon_r, lat_r): the physical east-west step is dlon_r * cos(lat_r)
    xy.x_scale = lambda lat, lon: math.cos(xy(lat, lon)[1])
    return xy


def reference_angle(xy, lat, lon, eps=1e-5):
    x0, y0 = xy(lat - eps, lon)  # central difference
    x1, y1 = xy(lat + eps, lon)
    dx, dy = x1 - x0, y1 - y0
    scale = getattr(xy, "x_scale", None)
    if dx > math.pi:  # a longitude wrap of the rotated frame
        dx -= 2 * math.pi
    elif dx < -math.pi:
        dx += 2 * math.pi
    if scale is not None:
        dx *= scale(lat, lon)
    return math.atan2(-dx, dy)


LAMBERT_HRRR = {
    "gridType": "lambert",
    "LoVInDegrees": 262.5,
    "Latin1InDegrees": 38.5,
    "Latin2InDegrees": 38.5,
}
CASES = {
    "tangent_lambert": (LAMBERT_HRRR, forward_lambert(262.5, 38.5, 38.5)),
    "secant_lambert": (
        {
            "gridType": "lambert",
            "LoVInDegrees": 265.0,
            "Latin1InDegrees": 25.0,
            "Latin2InDegrees": 50.0,
        },
        forward_lambert(265.0, 25.0, 50.0),
    ),
    "southern_lambert": (
        {
            "gridType": "lambert",
            "LoVInDegrees": 135.0,
            "Latin1InDegrees": -30.0,
            "Latin2InDegrees": -60.0,
        },
        forward_lambert(135.0, -30.0, -60.0),
    ),
    "north_polar": (
        {
            "gridType": "polar_stereographic",
            "orientationOfTheGridInDegrees": -105.0,
            "projectionCentreFlag": 0,
        },
        forward_polar(-105.0, south=False),
    ),
    "south_polar": (
        {
            "gridType": "polar_stereographic",
            "orientationOfTheGridInDegrees": 0.0,
            "projectionCentreFlag": 128,
        },
        forward_polar(0.0, south=True),
    ),
    "rotated_40_10": (
        {
            "gridType": "rotated_ll",
            "latitudeOfSouthernPoleInDegrees": -40.0,
            "longitudeOfSouthernPoleInDegrees": 10.0,
        },
        forward_rotated(-40.0, 10.0),
    ),
    "rotated_0_0": (
        {
            "gridType": "rotated_ll",
            "latitudeOfSouthernPoleInDegrees": 0.0,
            "longitudeOfSouthernPoleInDegrees": 0.0,
        },
        forward_rotated(0.0, 0.0),
    ),
}


def lattice(case):
    lats = (
        [10.0, 25.0, 38.5, 45.0, 60.0] if "south" not in case else [-70.0, -45.0, -20.0]
    )
    if case == "south_polar":
        lats = [-80.0, -60.0, -30.0]
    if case.startswith("north_polar"):
        lats = [30.0, 50.0, 75.0]
    lons = [-170.0, -120.0, -60.0, -10.0, 0.0, 15.0, 80.0, 135.0, 170.0]
    return [(la, lo) for la in lats for lo in lons]


@pytest.mark.parametrize("case", list(CASES))
def test_rotation_angle_matches_the_finite_difference(case):
    keys, xy = CASES[case]
    points = lattice(case)
    # unit wind along the grid +x and the grid +y axis: (u_e, v_e) = (cos a, -sin a) and (sin a, cos a)
    lat = [p[0] for p in points]
    lon = [p[1] for p in points]
    ones, zeros = [1.0] * len(points), [0.0] * len(points)
    ue, ve = rotate_wind(zeros, ones, lat, lon, keys)  # grid +y: bearing a
    for (la, lo), east, north in zip(points, ue.to_pylist(), ve.to_pylist()):
        a = reference_angle(xy, la, lo)
        assert east == pytest.approx(math.sin(a), abs=1e-6), (la, lo)
        assert north == pytest.approx(math.cos(a), abs=1e-6), (la, lo)
    ue, ve = rotate_wind(
        ones, zeros, lat, lon, keys
    )  # grid +x: a quarter turn clockwise further
    for (la, lo), east, north in zip(points, ue.to_pylist(), ve.to_pylist()):
        a = reference_angle(xy, la, lo)
        assert east == pytest.approx(math.cos(a), abs=1e-6), (la, lo)
        assert north == pytest.approx(-math.sin(a), abs=1e-6), (la, lo)


@pytest.mark.parametrize("case", list(CASES))
def test_rotation_preserves_the_speed(case):
    keys, _ = CASES[case]
    rng = random.Random(3)
    points = lattice(case)
    u = [rng.uniform(-20, 20) for _ in points]
    v = [rng.uniform(-20, 20) for _ in points]
    ue, ve = rotate_wind(u, v, [p[0] for p in points], [p[1] for p in points], keys)
    assert_close(hypot(ue.to_pylist(), ve.to_pylist()), hypot(u, v))


def test_lambert_on_the_central_meridian_is_unchanged():
    ue, ve = rotate_wind(
        [3.0, -4.0], [5.0, 6.0], [30.0, 50.0], [262.5, -97.5], LAMBERT_HRRR
    )
    assert_close(ue.to_pylist(), [3.0, -4.0])
    assert_close(ve.to_pylist(), [5.0, 6.0])


def test_lambert_signs_east_and_west_of_lov():
    ue, ve = rotate_wind(
        [10.0, 10.0], [0.0, 0.0], [40.0, 40.0], [-80.0, -115.0], LAMBERT_HRRR
    )
    assert ve[0].as_py() < 0  # east of LoV: a grid-x wind blows a little to the south
    assert ve[1].as_py() > 0  # west of LoV: a little to the north
    assert ue[0].as_py() < 10 and ue[1].as_py() < 10


def test_rotate_wind_accepts_chunked_arrays_and_nulls():
    u = pa.chunked_array([[1.0, None], [3.0]])
    ue, ve = rotate_wind(
        u, [1, 2, 3], [40.0, 40.0, 40.0], [-80.0, -80.0, None], LAMBERT_HRRR
    )
    assert ue.type == pa.float64()
    assert ue.null_count == 2 and ve.null_count == 1 + 1
    assert ue[0].as_py() is not None
    with pytest.raises(ValueError, match="different lengths"):
        rotate_wind([1.0], [1.0, 2.0], [1.0], [1.0], LAMBERT_HRRR)


def test_rotate_wind_passes_earth_relative_winds_through():
    for grid in ({"gridType": "regular_ll"}, {"gridType": "mercator"}):
        ue, ve = rotate_wind([1, 2], [3, 4], [50.0, 50.0], [10.0, 20.0], grid)
        assert (ue.to_pylist(), ve.to_pylist()) == ([1.0, 2.0], [3.0, 4.0])
        assert ue.type == pa.float64()
    flagged_off = dict(LAMBERT_HRRR, uvRelativeToGrid=0)
    ue, ve = rotate_wind([1.0], [3.0], [50.0], [-80.0], flagged_off)
    assert (ue.to_pylist(), ve.to_pylist()) == ([1.0], [3.0])
    message = next(iter(GribReader(NORWAY)))  # a regular_ll message
    ue, ve = rotate_wind([1.0], [3.0], [50.0], [10.0], message)
    assert (ue.to_pylist(), ve.to_pylist()) == ([1.0], [3.0])


def test_rotate_wind_errors():
    with pytest.raises(ValueError, match="lambert_azimuthal_equal_area"):
        rotate_wind(
            [1.0], [1.0], [50.0], [10.0], {"gridType": "lambert_azimuthal_equal_area"}
        )
    with pytest.raises(ValueError, match="LoVInDegrees"):
        rotate_wind(
            [1.0],
            [1.0],
            [50.0],
            [10.0],
            {"gridType": "lambert", "Latin1InDegrees": 30.0, "Latin2InDegrees": 30.0},
        )
    assert gribtoarrow.rotate_wind is rotate_wind


# --- GRIB fixtures: grid-relative winds on real grids ---------------------------------------------------------

GRID_KEYS = (
    "gridType",
    "uvRelativeToGrid",
    "resolutionAndComponentFlags",
    "LoVInDegrees",
    "Latin1InDegrees",
    "Latin2InDegrees",
    "orientationOfTheGridInDegrees",
    "projectionCentreFlag",
    "latitudeOfSouthernPoleInDegrees",
    "longitudeOfSouthernPoleInDegrees",
)
FIXTURES = {
    "lambert": TESTS / "wind_lambert_grid_relative.grib2",
    "polar_stereographic": TESTS / "wind_polar_stereo_grid_relative.grib2",
    "rotated_ll": TESTS / "wind_rotated_ll_grid_relative.grib2",
}


def fixture_fields(path):
    """(grid keys, [(lat, lon, u, v) lists per pair], pairs in file order) of a fixture."""
    messages = list(GribReader(path))
    keys = {k: messages[0].try_get_key(k) for k in GRID_KEYS}
    pairs = []
    for i in range(0, len(messages), 2):
        mu, mv = messages[i], messages[i + 1]
        assert (mu.variable, mv.variable) == ("10u", "10v")
        du, dv = mu.get_data(), mv.get_data()
        pairs.append(
            (
                du["Latitudes"].to_pylist(),
                du["Longitudes"].to_pylist(),
                du["Values"].to_pylist(),
                dv["Values"].to_pylist(),
            )
        )
    return keys, pairs


def reference_rotation(xy, lats, lons, us, vs):
    east, north = [], []
    for la, lo, u, v in zip(lats, lons, us, vs):
        a = reference_angle(xy, la, lo)
        east.append(u * math.cos(a) + v * math.sin(a))
        north.append(-u * math.sin(a) + v * math.cos(a))
    return east, north


def fixture_reference_map(keys):
    if keys["gridType"] == "lambert":
        return forward_lambert(
            keys["LoVInDegrees"], keys["Latin1InDegrees"], keys["Latin2InDegrees"]
        )
    if keys["gridType"] == "polar_stereographic":
        return forward_polar(
            keys["orientationOfTheGridInDegrees"],
            bool(int(keys["projectionCentreFlag"]) & 128),
        )
    return forward_rotated(
        keys["latitudeOfSouthernPoleInDegrees"],
        keys["longitudeOfSouthernPoleInDegrees"],
    )


@pytest.fixture(params=list(FIXTURES), ids=list(FIXTURES))
def fixture(request):
    path = FIXTURES[request.param]
    keys, pairs = fixture_fields(path)
    assert keys["gridType"] == request.param
    assert keys["uvRelativeToGrid"] == 1 or keys["resolutionAndComponentFlags"] & 8
    return path, keys, pairs, fixture_reference_map(keys)


def test_fixture_whole_field(fixture):
    path, keys, pairs, xy = fixture
    out = wind(GribReader(path), keep_components=True)
    n = len(pairs[0][0])
    assert out.num_rows == 2 * n
    want_u, want_v = [], []
    for lats, lons, us, vs in pairs:
        east, north = reference_rotation(xy, lats, lons, us, vs)
        want_u += east
        want_v += north
    assert_close(out["u"].to_pylist(), want_u)
    assert_close(out["v"].to_pylist(), want_v)
    raw_speed = [s for _, _, us, vs in pairs for s in hypot(us, vs)]
    assert_close(out["wind_speed"].to_pylist(), raw_speed)
    d = out["wind_direction"].to_pylist()
    assert min(d) >= 0 and max(d) < 360
    # the first pair is a wind of (10, 0) in grid axes: the earth-relative u is below 10 except on the axis
    assert max(out["u"].to_pylist()[:n]) <= 10 + 1e-9
    assert any(abs(x) > 1e-3 for x in out["v"].to_pylist()[:n])
    # wind_fields concatenated equals wind
    tables = list(wind_fields(GribReader(path), keep_components=True))
    assert len(tables) == 2
    assert pa.concat_tables(tables).equals(out)
    # rotate_wind of the raw components gives the same
    lats, lons, us, vs = pairs[1]
    message = next(iter(GribReader(path)))
    east, north = rotate_wind(us, vs, lats, lons, message)
    assert_close(east.to_pylist(), out["u"].to_pylist()[n:])
    assert_close(north.to_pylist(), out["v"].to_pylist()[n:])


def test_fixture_with_locations(fixture):
    path, keys, pairs, xy = fixture
    lats, lons, _, _ = pairs[0]
    n = len(lats)
    picks = [n // 3, n // 2, 2 * n // 3]
    locations = pa.table(
        {"lat": [lats[i] for i in picks], "lon": [lons[i] for i in picks]}
    )
    for options in ({}, {"neighbours": 4}, {"neighbours": 4, "interpolate": "idw"}):
        reader = GribReader(path).with_locations(locations, **options)
        out = wind(reader, keep_components=True)
        assert out.num_rows >= 2 * 3
        assert "u" in out.column_names
        raw = wind_raw_located(path, locations, options)
        east, north = rotate_wind(raw["u"], raw["v"], raw["lat"], raw["lon"], keys)
        assert_close(out["u"].to_pylist(), east.to_pylist())
        assert_close(out["v"].to_pylist(), north.to_pylist())
        assert out["u"].to_pylist() != raw["u"]
        assert_close(out["wind_speed"].to_pylist(), hypot(raw["u"], raw["v"]))
    # without interpolation the rotation is the one of the reference finite difference at the grid point
    out = wind(GribReader(path).with_locations(locations), keep_components=True)
    nlat, nlon = out["nearestlatitude"].to_pylist(), out["nearestlongitude"].to_pylist()
    raw = wind_raw_located(path, locations, {})
    east, north = reference_rotation(xy, nlat, nlon, raw["u"], raw["v"])
    assert_close(out["u"].to_pylist(), east)
    assert_close(out["v"].to_pylist(), north)
    assert len(list(wind_fields(GribReader(path).with_locations(locations)))) == 2


def wind_raw_located(path, locations, options):
    """The unrotated u, v and nearest point coordinates of the located values, in the order wind() returns."""
    rows = {"u": [], "v": [], "lat": [], "lon": []}
    messages = list(GribReader(path).with_locations(locations, **options))
    by_step = {}
    for m in messages:
        by_step.setdefault(m.step, {})[m.variable] = m.get_data_with_locations()
    for step in sorted(by_step):
        du, dv = by_step[step]["10u"], by_step[step]["10v"]
        rows["u"] += du["value"].to_pylist()
        rows["v"] += dv["value"].to_pylist()
        rows["lat"] += du["nearestlatitude"].to_pylist()
        rows["lon"] += du["nearestlongitude"].to_pylist()
    return rows


def test_fixture_with_shapes(fixture):
    path, keys, pairs, xy = fixture
    lats, lons, _, _ = pairs[0]
    n = len(lats)
    i = n // 2
    # a small box around a grid point (about 0.3 degrees)
    la, lo = lats[i], lons[i]
    d = 0.3
    box = {
        "type": "Polygon",
        "coordinates": [
            [
                [lo - d, la - d],
                [lo + d, la - d],
                [lo + d, la + d],
                [lo - d, la + d],
                [lo - d, la - d],
            ]
        ],
    }
    reader = GribReader(path).with_shapes({"box": box})
    out = wind(reader, keep_components=True)
    assert out.num_rows > 0
    by_step = {}
    for m in GribReader(path).with_shapes({"box": box}):
        by_step.setdefault(m.step, {})[m.variable] = m.get_data_in_shapes()
    rows = {"u": [], "v": [], "lat": [], "lon": []}
    for step in sorted(by_step):
        du, dv = by_step[step]["10u"], by_step[step]["10v"]
        rows["u"] += du["value"].to_pylist()
        rows["v"] += dv["value"].to_pylist()
        rows["lat"] += du["latitude"].to_pylist()
        rows["lon"] += du["longitude"].to_pylist()
    east, north = rotate_wind(rows["u"], rows["v"], rows["lat"], rows["lon"], keys)
    assert_close(out["u"].to_pylist(), east.to_pylist())
    assert_close(out["v"].to_pylist(), north.to_pylist())
    ref_e, ref_n = reference_rotation(
        xy, rows["lat"], rows["lon"], rows["u"], rows["v"]
    )
    assert_close(out["u"].to_pylist(), ref_e)
    assert_close(out["v"].to_pylist(), ref_n)
