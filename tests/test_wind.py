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


def test_grid_relative_wind_raises(monkeypatch):
    original = GribMessage.try_get_key

    def flagged(self, name):
        if name == "uvRelativeToGrid":
            return 1
        if name == "gridType":
            return "lambert"
        return original(self, name)

    monkeypatch.setattr(GribMessage, "try_get_key", flagged)
    with pytest.raises(ValueError, match=r"10u.*grid-relative.*lambert"):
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
