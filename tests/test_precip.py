"""Precipitation type and snow depth (#66): `precip_type`, `snow_depth` and their streaming forms."""

import itertools
import math
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pytest

import gribtoarrow as gta

TESTS = Path(__file__).resolve().parent
GEFS = TESTS / "gep01.t00z.pgrb2a.0p50.f003"
ECMWF_TP = TESTS / "windows_ecmwf_tp.grib2"
T0 = datetime(2023, 12, 8, 3)


_IDS = itertools.count()


def field(name, values, *, step=3, start=0, pid=1, level=0, level_type="surface", time=T0):
    """The rows of one field as to_table gives them."""
    n = len(values)
    return pa.table(
        {
            "message_id": pa.array([next(_IDS)] * n, pa.int64()),
            "shortName": pa.array([name] * n),
            "parameterId": pa.array([pid] * n, pa.int32()),
            "step": pa.array([step] * n, pa.int64()),
            "startStep": pa.array([start] * n, pa.int64()),
            "level": pa.array([level] * n, pa.int64()),
            "typeOfLevel": pa.array([level_type] * n),
            "datetime": pa.array([time] * n, pa.timestamp("us")),
            "Latitudes": pa.array([50.0 + i for i in range(n)]),
            "Longitudes": pa.array([0.0] * n),
            "Values": pa.array(values, pa.float64()),
        }
    )


def flags(rain, snow, frzr, icep, **kwargs):
    return pa.concat_tables(
        [
            field("crain", rain, **kwargs),
            field("csnow", snow, **kwargs),
            field("cfrzr", frzr, **kwargs),
            field("cicep", icep, **kwargs),
        ]
    )


def test_table_of_types_matches_code_table():
    assert gta.PRECIP_TYPES[3] == "Freezing rain"
    assert gta.PRECIP_TYPES[5] == "Snow"
    assert gta.PRECIP_TYPES[8] == "Ice pellets"
    assert gta.PRECIP_TYPES[1] == "Rain"
    assert gta.PRECIP_TYPES[0] == "No precipitation"


def test_flags_severity_order_hand_checked():
    #          dry  rain snow rain+snow snow+icep icep+frzr rain+frzr all
    rain = [0, 1, 0, 1, 0, 0, 1, 1]
    snow = [0, 0, 1, 1, 1, 0, 0, 1]
    frzr = [0, 0, 0, 0, 0, 1, 1, 1]
    icep = [0, 0, 0, 0, 1, 1, 0, 1]
    out = gta.precip_type(flags(rain, snow, frzr, icep))
    assert out["precip_type"].to_pylist() == [0, 1, 5, 5, 8, 3, 3, 3]
    assert out["precip_type_name"].to_pylist() == [
        "No precipitation", "Rain", "Snow", "Snow", "Ice pellets", "Freezing rain", "Freezing rain", "Freezing rain",
    ]  # fmt: skip
    assert out.column_names == [
        "step", "startStep", "level", "typeOfLevel", "datetime", "Latitudes", "Longitudes", "precip_type",
        "precip_type_name",
    ]  # fmt: skip


def test_fractional_flags_threshold():
    rain = [0.6, 0.49, 0.5, 0.3]
    snow = [0.4, 0.51, 0.5, 0.3]
    zero = [0.0] * 4
    out = gta.precip_type(flags(rain, snow, zero, zero))
    assert out["precip_type"].to_pylist() == [1, 5, 5, 0]
    low = gta.precip_type(flags(rain, snow, zero, zero), threshold=0.3)
    assert low["precip_type"].to_pylist() == [5, 5, 5, 5]
    high = gta.precip_type(flags(rain, snow, zero, zero), threshold=0.55)
    assert high["precip_type"].to_pylist() == [1, 0, 0, 0]


def test_mixture_option():
    rain = [1, 1, 1, 0]
    snow = [1, 1, 0, 1]
    frzr = [0, 1, 0, 0]
    zero = [0] * 4
    out = gta.precip_type(flags(rain, snow, frzr, zero), mixture=True)
    assert out["precip_type"].to_pylist() == [7, 3, 1, 5]


def test_null_flag_gives_null_type():
    rain = [1.0, None, 0.0, float("nan")]
    zero = [0.0, 0.0, 0.0, 0.0]
    out = gta.precip_type(flags(rain, zero, zero, zero))
    assert out["precip_type"].to_pylist() == [1, None, 0, None]
    assert out["precip_type_name"].to_pylist() == ["Rain", None, "No precipitation", None]


def test_missing_flag_variable_can_be_dropped():
    both = flags([1, 0], [0, 1], [0, 0], [0, 0])
    without = both.filter(pa.compute.invert(pa.compute.equal(both["shortName"], "cicep")))
    with pytest.raises(ValueError, match="cicep"):
        gta.precip_type(without)
    out = gta.precip_type(without, ice_pellets=None)
    assert out["precip_type"].to_pylist() == [1, 5]


def test_code_field():
    values = [0, 1, 3, 5, 6, 7, 8, 11, 12, 255, None, 99, 4.9]
    out = gta.precip_type(field("ptype", values, pid=260015, start=3))
    assert out["precip_type"].to_pylist() == [0, 1, 3, 5, 6, 7, 8, 11, 12, None, None, 99, 5]
    assert out["precip_type_name"].to_pylist() == [
        "No precipitation", "Rain", "Freezing rain", "Snow", "Wet snow", "Mixture of rain and snow", "Ice pellets",
        "Drizzle", "Freezing drizzle", None, None, None, "Snow",
    ]  # fmt: skip


def test_code_field_name_and_encoding():
    table = field("ptype_3h", [1, 5])
    out = gta.precip_type(table, code="ptype_3h")
    assert out["precip_type"].to_pylist() == [1, 5]
    with pytest.raises(ValueError, match="no 'ptype'"):
        gta.precip_type(table, encoding="code")


def test_both_encodings_raise_under_auto():
    table = pa.concat_tables([field("ptype", [1]), flags([1], [0], [0], [0])])
    with pytest.raises(ValueError, match="both"):
        gta.precip_type(table)
    assert gta.precip_type(table, encoding="code")["precip_type"].to_pylist() == [1]
    assert gta.precip_type(table, encoding="flags")["precip_type"].to_pylist() == [1]


def test_pairing_by_step_and_member():
    a = flags([1, 0], [0, 1], [0, 0], [0, 0], step=3)
    b = flags([0, 0], [1, 1], [0, 0], [0, 0], step=6, start=3)
    out = gta.precip_type(pa.concat_tables([a, b]))
    assert out["step"].to_pylist() == [3, 3, 6, 6]
    assert out["startStep"].to_pylist() == [0, 0, 3, 3]
    assert out["precip_type"].to_pylist() == [1, 5, 5, 5]


def test_unpaired_fields_raise():
    table = flags([1], [0], [0], [0])
    other = flags([1], [0], [0], [0], step=6)
    table = pa.concat_tables([table, other.filter(pa.compute.not_equal(other["shortName"], "csnow"))])
    with pytest.raises(ValueError, match="missing"):
        gta.precip_type(table)


def test_different_windows_or_points_raise():
    good = flags([1], [0], [0], [0])
    shifted = pa.concat_tables([good.slice(0, 3), field("cicep", [0], start=1)])
    with pytest.raises(ValueError, match="startStep"):
        gta.precip_type(shifted)
    short = pa.concat_tables([good.slice(0, 3), field("cicep", [0, 0])])
    with pytest.raises(ValueError, match="rows"):
        gta.precip_type(short)


def test_argument_errors():
    table = flags([1], [0], [0], [0])
    with pytest.raises(ValueError, match="encoding"):
        gta.precip_type(table, encoding="x")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="threshold"):
        gta.precip_type(table, threshold=0)
    with pytest.raises(ValueError, match="at least one"):
        gta.precip_type(table, rain=None, snow=None, freezing_rain=None, ice_pellets=None)
    with pytest.raises(TypeError):
        gta.precip_type("file.grib2")


def test_gefs_flags_from_reader_stream_and_table_agree():
    reader = gta.open(GEFS)
    table = gta.precip_type(reader)
    names = set(table["precip_type_name"].to_pylist())
    assert names <= set(gta.PRECIP_TYPES.values())
    assert table.num_rows == 259920
    assert table["step"][0].as_py() == 3 and table["startStep"][0].as_py() == 0
    tables = list(gta.precip_type_fields(gta.open(GEFS)))
    assert len(tables) == 1 and tables[0].equals(table)
    from_table = gta.precip_type(gta.open(GEFS).to_table())
    assert from_table.equals(table.drop_columns("member"))
    # the codes follow the flags of the file point by point
    flat = gta.open(GEFS).to_table()
    code = {n: flat.filter(pa.compute.equal(flat["shortName"].cast(pa.string()), n))["Values"].to_pylist() for n in
            ("crain", "csnow", "cfrzr", "cicep")}  # fmt: skip
    expected = []
    for r, s, z, i in zip(code["crain"], code["csnow"], code["cfrzr"], code["cicep"]):
        expected.append(3 if z >= 0.5 else 8 if i >= 0.5 else 5 if s >= 0.5 else 1 if r >= 0.5 else 0)
    assert table["precip_type"].to_pylist() == expected


def test_gefs_with_locations():
    stations = pa.table({"name": ["a", "b"], "lat": [51.5, 40.0], "lon": [-0.1, -100.0]})
    reader = gta.open(GEFS).with_locations(stations)
    out = gta.precip_type(reader)
    assert out.num_rows == 2
    assert set(out["precip_type_name"].to_pylist()) <= set(gta.PRECIP_TYPES.values())


def test_reader_without_the_fields_raises():
    with pytest.raises(ValueError, match="no 'ptype'"):
        gta.precip_type(gta.open(ECMWF_TP))


# ---------------------------------------------------------------------------------------------------------------------
# Snow depth


def test_ratio_function():
    got = gta.snow_to_liquid_ratio([273.15, 268.15, 263.15, 243.15, 290.0, None]).to_pylist()
    ref = [1000 / (67.92 + 51.25 * math.exp(min(t - 273.15, 0) / 2.59)) for t in (273.15, 268.15, 263.15, 243.15, 290.0)]
    assert got[:5] == pytest.approx(ref)
    assert got[5] is None
    assert got[0] == pytest.approx(8.39, abs=0.01)
    assert got[0] == got[4]  # no lower than the ratio at 0 degC
    assert got[2] > got[1] > got[0]


def test_depth_fixed_ratio_units():
    metres = field("sf", [0.001, 0.0, None], pid=144)
    out = gta.snow_depth(metres)
    assert out["snow_depth"].to_pylist() == [pytest.approx(0.01), 0.0, None]
    assert "Values" not in out.column_names
    ncep = field("sf", [1.0, 2.5], pid=228144)  # kg m**-2
    assert gta.snow_depth(ncep)["snow_depth"].to_pylist() == [pytest.approx(0.01), pytest.approx(0.025)]
    assert gta.snow_depth(ncep, ratio=15)["snow_depth"].to_pylist() == [pytest.approx(0.015), pytest.approx(0.0375)]
    mm = field("asnow", [2.0], pid=1)
    assert gta.snow_depth(mm, "asnow", water_units="mm")["snow_depth"].to_pylist() == [pytest.approx(0.02)]
    assert gta.snow_depth(mm, "asnow", water_units="m")["snow_depth"].to_pylist() == [pytest.approx(20.0)]


def test_depth_unknown_units_raise():
    with pytest.raises(ValueError, match="water_units"):
        gta.snow_depth(field("asnow", [1.0], pid=1), "asnow")


def test_depth_temperature_ratio_pairs_fields():
    snowfall = field("sf", [0.001, 0.001], pid=144)
    temp = field("2t", [273.15, 263.15], start=3, level=2, level_type="heightAboveGround")  # startStep and level differ
    out = gta.snow_depth(pa.concat_tables([snowfall, temp]), ratio="temperature")
    ratios = gta.snow_to_liquid_ratio([273.15, 263.15]).to_pylist()
    assert out["snow_depth"].to_pylist() == pytest.approx([0.001 * r for r in ratios])
    assert out["startStep"].to_pylist() == [0, 0]
    assert out["typeOfLevel"].to_pylist() == ["surface"] * 2
    celsius = field("2t", [0.0, -10.0], start=3)
    again = gta.snow_depth(pa.concat_tables([snowfall, celsius]), ratio="temperature", temperature_units="degC")
    assert again["snow_depth"].to_pylist() == pytest.approx(out["snow_depth"].to_pylist())
    with pytest.raises(ValueError, match="missing"):
        gta.snow_depth(snowfall, ratio="temperature")
    null_t = field("2t", [None, 263.15], start=3)
    assert gta.snow_depth(pa.concat_tables([snowfall, null_t]), ratio="temperature")["snow_depth"][0].as_py() is None


def test_depth_argument_errors():
    table = field("sf", [1.0], pid=144)
    for bad in (0, -1, "x", float("nan"), True):
        with pytest.raises(ValueError, match="ratio"):
            gta.snow_depth(table, ratio=bad)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="temperature_units"):
        gta.snow_depth(table, temperature_units="F")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="water_units"):
        gta.snow_depth(table, water_units="cm")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="no 'sf'"):
        gta.snow_depth(field("tp", [1.0]))


def test_depth_from_deaccumulated_reader():
    # tp stands in for sf: an ECMWF accumulation in m, from the start of the run
    def derived():
        return gta.open(ECMWF_TP).with_derived(gta.deaccumulated("tp", interval=1), original="drop")

    out = gta.snow_depth(derived(), "tp")
    plain = derived().to_table()
    plain = plain.filter(pa.compute.equal(plain["shortName"].cast(pa.string()), "tp"))
    assert out["snow_depth"].to_pylist() == pytest.approx([v * 10 for v in plain["Values"].to_pylist()])
    assert len(list(gta.snow_depth_fields(derived(), "tp"))) == 12
    # the snowfall of GFS-like kg m**-2 data: pass the units
    mm = gta.snow_depth(derived(), "tp", water_units="mm")
    assert mm["snow_depth"].to_pylist() == pytest.approx([v / 100 for v in plain["Values"].to_pylist()])


def test_depth_temperature_ratio_from_reader():
    # GEFS f003: tp is kg m**-2 over 0-3 h at the surface, 2t is K at step 3 at 2 m
    out = gta.snow_depth(gta.open(GEFS), "tp", ratio="temperature")
    assert out.num_rows == 259920 and out["step"][0].as_py() == 3
    flat = gta.open(GEFS).to_table()
    tp = flat.filter(pa.compute.equal(flat["shortName"].cast(pa.string()), "tp"))["Values"].to_pylist()
    t2 = flat.filter(pa.compute.equal(flat["shortName"].cast(pa.string()), "2t"))["Values"].to_pylist()
    ratio = gta.snow_to_liquid_ratio(t2).to_pylist()
    want = [w / 1000 * r for w, r in zip(tp, ratio)]
    assert out["snow_depth"].to_pylist() == pytest.approx(want)
    assert gta.snow_depth(gta.open(GEFS).to_table(), "tp", ratio="temperature", water_units="kg m**-2").equals(
        out.drop_columns("member")
    )


def test_depth_unpaired_hourly_fields_raise():
    # tp of every hour, 2t only at step 3: the other windows have no temperature
    derived = gta.open(ECMWF_TP).with_derived(gta.deaccumulated("tp", interval=1), original="drop")
    with pytest.raises(ValueError, match="without all their partners"):
        gta.snow_depth(derived, "tp", ratio="temperature")
