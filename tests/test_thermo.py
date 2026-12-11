"""Derived thermodynamic variables (#54): the maths, tables and readers."""

import itertools
import math
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pytest

import gribtoarrow as gta

TESTS = Path(__file__).resolve().parent
GEFS = TESTS / "gep01.t00z.pgrb2a.0p50.f003"
T0 = datetime(2023, 12, 8, 3)
_IDS = itertools.count()


def field(
    name,
    values,
    *,
    step=3,
    level=2,
    level_type="heightAboveGround",
    time=T0,
    member=None,
):
    n = len(values)
    columns = {
        "message_id": pa.array([next(_IDS)] * n, pa.int64()),
        "shortName": pa.array([name] * n),
        "parameterId": pa.array([1] * n, pa.int32()),
        "step": pa.array([step] * n, pa.int64()),
        "startStep": pa.array([step] * n, pa.int64()),
        "level": pa.array([level] * n, pa.int64()),
        "typeOfLevel": pa.array([level_type] * n),
        "datetime": pa.array([time] * n, pa.timestamp("us")),
    }
    if member is not None:
        columns["member"] = pa.array([member] * n, pa.int64())
    columns["Latitudes"] = pa.array([50.0 + i for i in range(n)])
    columns["Longitudes"] = pa.array([0.0] * n)
    columns["Values"] = pa.array(values, pa.float64())
    return pa.table(columns)


def close(a, b, rel=1e-9, abs=1e-9):
    return a == pytest.approx(b, rel=rel, abs=abs)


# ---------------------------------------------------------------------------------------------------------------------
# The maths


def test_saturation_vapour_pressure_reference_values():
    # at the triple point both phases are a1; reference values (WMO / Murphy and Koop 2005) within 0.3 %
    water = gta.saturation_vapour_pressure([273.16, 293.15, 303.15, 263.15]).to_pylist()
    assert water[0] == pytest.approx(611.21)
    assert water[1] == pytest.approx(2338.8, rel=3e-3)
    assert water[2] == pytest.approx(4246.0, rel=3e-3)
    assert water[3] == pytest.approx(286.5, rel=3e-3)  # supercooled water
    ice = gta.saturation_vapour_pressure(
        [273.16, 263.15, 253.15], phase="ice"
    ).to_pylist()
    assert ice[0] == pytest.approx(611.21)
    assert ice[1] == pytest.approx(259.9, rel=3e-3)
    assert ice[2] == pytest.approx(103.3, rel=3e-3)


def test_mixed_phase_is_water_above_triple_point_ice_below_250_and_blends_between():
    t = [280.0, 273.16, 250.16, 240.0, 261.66]
    mixed = gta.saturation_vapour_pressure(t, phase="mixed").to_pylist()
    water = gta.saturation_vapour_pressure(t, phase="water").to_pylist()
    ice = gta.saturation_vapour_pressure(t, phase="ice").to_pylist()
    assert mixed[0] == pytest.approx(water[0])
    assert mixed[1] == pytest.approx(water[1])
    assert mixed[2] == pytest.approx(ice[2])
    assert mixed[3] == pytest.approx(ice[3])
    alpha = ((261.66 - 250.16) / 23.0) ** 2  # 0.25
    assert mixed[4] == pytest.approx(alpha * water[4] + (1 - alpha) * ice[4])


def test_relative_humidity_from_dewpoint_hand_checked():
    rh = gta.relative_humidity_from_dewpoint(
        [293.15, 293.15, 300.0], [283.15, 293.15, 301.0]
    ).to_pylist()
    assert rh[0] == pytest.approx(52.5, abs=0.2)  # 20 degC, dewpoint 10 degC
    assert rh[1] == pytest.approx(100.0)
    assert rh[2] > 100.0  # a dewpoint above the temperature is not clipped


def test_dewpoint_round_trip_every_phase():
    t = [300.0, 280.0, 265.0, 245.0]
    rh = [80.0, 35.0, 90.0, 60.0]
    for phase in ("water", "ice", "mixed"):
        td = gta.dewpoint_from_relative_humidity(t, rh, phase=phase)
        back = gta.relative_humidity_from_dewpoint(t, td, phase=phase).to_pylist()
        assert back == pytest.approx(rh, rel=1e-12)


def test_dewpoint_nulls_and_dry_air():
    td = gta.dewpoint_from_relative_humidity(
        [290.0, None, 290.0, 290.0, float("nan")], [50.0, 50.0, None, 0.0, 50.0]
    )
    values = td.to_pylist()
    assert values[0] is not None and values[0] < 290.0
    assert values[1:] == [None, None, None, None]


def test_vapour_pressure_from_specific_humidity():
    # q = eps e / (p - (1 - eps) e): invert a chosen e
    eps = 287.0597 / 461.5250
    e, p = 1500.0, 100000.0
    q = eps * e / (p - (1 - eps) * e)
    assert gta.vapour_pressure_from_specific_humidity(
        [q, 0.0], [p, p]
    ).to_pylist() == pytest.approx([e, 0.0])


def test_bad_phase_and_lengths():
    with pytest.raises(ValueError, match="phase"):
        gta.saturation_vapour_pressure([280.0], phase="steam")
    with pytest.raises(ValueError, match="lengths"):
        gta.relative_humidity_from_dewpoint([280.0, 281.0], [270.0])


# ---------------------------------------------------------------------------------------------------------------------
# Tables


def test_relative_humidity_of_a_table():
    table = pa.concat_tables(
        [field("2t", [293.15, 280.0, None]), field("2d", [283.15, 280.0, 270.0])]
    )
    out = gta.relative_humidity(table)
    assert out.column_names == [
        "step", "startStep", "level", "typeOfLevel", "datetime", "Latitudes", "Longitudes", "relative_humidity",
    ]  # fmt: skip
    rh = out["relative_humidity"].to_pylist()
    assert rh[0] == pytest.approx(52.5, abs=0.2)
    assert rh[1] == pytest.approx(100.0)
    assert rh[2] is None


def test_relative_humidity_degc_table():
    table = pa.concat_tables([field("2t", [20.0]), field("2d", [10.0])])
    out = gta.relative_humidity(table, temperature_units="degC")
    assert out["relative_humidity"][0].as_py() == pytest.approx(52.5, abs=0.2)


def test_relative_humidity_pairs_by_time_and_member():
    t1, t2 = datetime(2024, 1, 1), datetime(2024, 1, 2)
    table = pa.concat_tables(
        [
            field("2t", [290.0], time=t1, member=0),
            field("2t", [290.0], time=t2, member=0),
            field("2t", [290.0], time=t1, member=1),
            field("2d", [290.0], time=t2, member=0),  # 100 %
            field("2d", [280.0], time=t1, member=1),
            field("2d", [270.0], time=t1, member=0),
        ]
    )
    out = gta.relative_humidity(table)
    got = {
        (r["datetime"], r["member"]): r["relative_humidity"] for r in out.to_pylist()
    }
    expected = {
        (t1, 0): gta.relative_humidity_from_dewpoint([290.0], [270.0])[0].as_py(),
        (t2, 0): 100.0,
        (t1, 1): gta.relative_humidity_from_dewpoint([290.0], [280.0])[0].as_py(),
    }
    assert got == pytest.approx(expected)


def test_relative_humidity_from_specific_humidity_on_pressure_levels():
    eps = 287.0597 / 461.5250
    t = 280.0
    es = gta.saturation_vapour_pressure([t])[0].as_py()
    rows = []
    for level, level_type, pascals in (
        (850, "isobaricInhPa", 85000.0),
        (50, "isobaricInPa", 50.0),
    ):
        e = 0.5 * es if level_type == "isobaricInhPa" else 0.2 * es
        e = min(e, pascals / 10)  # stay physical at 50 Pa
        q = eps * e / (pascals - (1 - eps) * e)
        rows += [
            field("t", [t], level=level, level_type=level_type),
            field("q", [q], level=level, level_type=level_type),
        ]
    out = gta.relative_humidity(pa.concat_tables(rows), "t", specific_humidity="q")
    by_level = {r["level"]: r["relative_humidity"] for r in out.to_pylist()}
    assert by_level[850] == pytest.approx(50.0)
    assert by_level[50] == pytest.approx(100 * min(0.2 * es, 5.0) / es)


def test_relative_humidity_from_specific_humidity_and_surface_pressure():
    eps = 287.0597 / 461.5250
    t, p = 290.0, 101325.0
    e = 0.7 * gta.saturation_vapour_pressure([t])[0].as_py()
    q = eps * e / (p - (1 - eps) * e)
    table = pa.concat_tables(
        [
            field("2t", [t]),
            field("2sh", [q]),
            field("sp", [p], level=0, level_type="surface"),
        ]
    )
    out = gta.relative_humidity(table, specific_humidity="2sh", pressure="sp")
    assert out["relative_humidity"][0].as_py() == pytest.approx(70.0)
    assert out["level"][0].as_py() == 2  # the columns of the temperature
    hpa = table.set_column(
        table.num_columns - 1,
        "Values",
        pc.if_else(pc.equal(table["shortName"], "sp"), p / 100, table["Values"]),
    )
    out = gta.relative_humidity(
        hpa, specific_humidity="2sh", pressure="sp", pressure_units="hPa"
    )
    assert out["relative_humidity"][0].as_py() == pytest.approx(70.0)


def test_pressure_level_needs_pressure_levels():
    table = pa.concat_tables([field("2t", [290.0]), field("2sh", [0.01])])
    with pytest.raises(ValueError, match="pressure levels"):
        gta.relative_humidity(table, specific_humidity="2sh")
    zarr_like = pa.concat_tables(
        [
            field("t", [280.0], level=850, level_type="level"),
            field("q", [0.005], level=850, level_type="level"),
        ]
    )
    with pytest.raises(ValueError, match="pressure levels"):
        gta.relative_humidity(zarr_like, "t", specific_humidity="q")
    out = gta.relative_humidity(
        zarr_like, "t", specific_humidity="q", pressure_units="hPa"
    )
    assert out["relative_humidity"][0].as_py() > 0


def test_dewpoint_of_a_table_and_from_specific_humidity():
    table = pa.concat_tables([field("2t", [293.15]), field("2r", [52.5])])
    td = gta.dewpoint(table)["dewpoint"][0].as_py()
    assert td == pytest.approx(283.15, abs=0.05)
    eps = 287.0597 / 461.5250
    e = gta.saturation_vapour_pressure([283.15])[0].as_py()
    q = eps * e / (85000.0 - (1 - eps) * e)
    levels = pa.concat_tables([field("q", [q], level=850, level_type="isobaricInhPa")])
    out = gta.dewpoint(levels, specific_humidity="q")
    assert out["dewpoint"][0].as_py() == pytest.approx(283.15)
    assert "relative_humidity" not in out.column_names


def test_missing_partner_and_ambiguity_raise():
    with pytest.raises(ValueError, match="have no"):
        gta.relative_humidity(
            pa.concat_tables(
                [
                    field("2t", [290.0]),
                    field("2t", [291.0], step=6),
                    field("2d", [280.0]),
                ]
            )
        )
    with pytest.raises(ValueError, match="no '2t', '2d'"):
        gta.relative_humidity(field("x", [1.0]))
    with pytest.raises(ValueError, match="ambiguous"):
        gta.relative_humidity(
            pa.concat_tables(
                [field("2t", [290.0]), field("2t", [291.0]), field("2d", [280.0])]
            )
        )


def test_argument_checks():
    table = pa.concat_tables([field("2t", [290.0]), field("2d", [280.0])])
    with pytest.raises(ValueError, match="different"):
        gta.relative_humidity(table, "2t", "2t")
    with pytest.raises(ValueError, match="temperature_units"):
        gta.relative_humidity(table, temperature_units="F")
    with pytest.raises(ValueError, match="pressure_units"):
        gta.dewpoint(table, specific_humidity="q", pressure_units="bar")
    with pytest.raises(ValueError, match="phase"):
        gta.dewpoint(table, phase="vapour")


# ---------------------------------------------------------------------------------------------------------------------
# Readers (GEFS: 2t / 2r, and t / r on 10 pressure levels)


def test_dewpoint_of_gefs_2m_matches_the_maths():
    out = gta.dewpoint(gta.open(GEFS))
    table = gta.open(GEFS).where(variable=["2t", "2r"]).to_table()
    t = table.filter(pc.equal(table["shortName"], "2t"))["Values"]
    rh = table.filter(pc.equal(table["shortName"], "2r"))["Values"]
    assert out.num_rows == len(t) == 259920
    expected = gta.dewpoint_from_relative_humidity(t, rh)
    assert out["dewpoint"].combine_chunks().equals(expected)
    assert out["member"].unique().to_pylist() == [1]
    assert pc.all(
        pc.less_equal(out["dewpoint"], pc.add(t, 1e-9))
    ).as_py()  # RH <= 100 %


def test_dewpoint_of_gefs_pressure_levels_and_round_trip():
    out = gta.dewpoint(gta.open(GEFS), "t", "r", phase="mixed")
    assert out.num_rows == 10 * 259920
    assert sorted(out["level"].unique().to_pylist()) == [
        10,
        50,
        100,
        200,
        250,
        500,
        700,
        850,
        925,
        1000,
    ]
    table = gta.open(GEFS).where(variable=["t", "r"]).to_table()
    for level in (1000, 500, 10):
        rows = table.filter(pc.equal(table["level"], level))
        t = rows.filter(pc.equal(rows["shortName"], "t"))["Values"]
        rh = rows.filter(pc.equal(rows["shortName"], "r"))["Values"]
        td = out.filter(pc.equal(out["level"], level))["dewpoint"]
        back = gta.relative_humidity_from_dewpoint(t, td, phase="mixed")
        positive = pc.greater(rh.combine_chunks(), 0.0)
        assert (
            pc.max(
                pc.abs(
                    pc.subtract(
                        pc.filter(back, positive),
                        pc.filter(rh.combine_chunks(), positive),
                    )
                )
            ).as_py()
            < 1e-9
        )


def test_relative_humidity_streams_and_matches_table_source():
    table = gta.open(GEFS).where(variable=["t", "r"]).to_table()
    from_table = gta.dewpoint(table, "t", "r", phase="mixed")
    parts = list(gta.dewpoint_fields(gta.open(GEFS), "t", "r", phase="mixed"))
    assert len(parts) == 10
    from_reader = pa.concat_tables(parts).drop_columns(["member"])
    key = [
        ("level", "ascending"),
        ("Latitudes", "ascending"),
        ("Longitudes", "ascending"),
    ]
    assert from_reader.sort_by(key).equals(from_table.sort_by(key))


def test_reader_with_locations_and_v1_names():
    stations = pa.table({"name": ["a", "b"], "lat": [51.5, 40.7], "lon": [-0.1, -74.0]})
    reader = gta.open(GEFS).with_locations(stations)
    out = gta.dewpoint(reader, names="v1")
    assert out.num_rows == 2
    assert "latitude" in out.column_names and "dewpoint" in out.column_names


# ---------------------------------------------------------------------------------------------------------------------
# Wind chill and heat index


def kelvin_of_f(f):
    return (f - 32) / 1.8 + 273.15


def f_of_kelvin(k):
    return (k - 273.15) * 1.8 + 32


MPH = 0.44704  # m s-1


def nws_heat_index(t, rh):
    """The NWS algorithm of the WPC page, in degF, written independently of the vectorised one."""
    hi = 0.5 * (t + 61.0 + (t - 68.0) * 1.2 + rh * 0.094)
    if (hi + t) / 2 < 80:
        return hi
    hi = (
        -42.379
        + 2.04901523 * t
        + 10.14333127 * rh
        - 0.22475541 * t * rh
        - 0.00683783 * t * t
        - 0.05481717 * rh * rh
        + 0.00122874 * t * t * rh
        + 0.00085282 * t * rh * rh
        - 0.00000199 * t * t * rh * rh
    )
    if rh < 13 and 80 <= t <= 112:
        hi -= ((13 - rh) / 4) * ((17 - abs(t - 95)) / 17) ** 0.5
    if rh > 85 and 80 <= t <= 87:
        hi += ((rh - 85) / 10) * ((87 - t) / 5)
    return hi


def test_wind_chill_nws_chart_values():
    # NWS chart (degF, mph): 0 at 15 -> -19; 30 at 10 -> 21; 20 at 5 -> 13; 40 at 30 -> 28
    cases = [(0, 15, -19), (30, 10, 21), (20, 5, 13), (40, 30, 28)]
    out = gta.wind_chill_temperature(
        [kelvin_of_f(t) for t, _, _ in cases], [v * MPH for _, v, _ in cases]
    ).to_pylist()
    for got, (_, _, chart) in zip(out, cases):
        assert round(f_of_kelvin(got)) == chart


def test_wind_chill_formula_in_celsius_and_kmh():
    t, v = -10.0, 20.0  # degC, km/h
    expected = 13.12 + 0.6215 * t - 11.37 * v**0.16 + 0.3965 * t * v**0.16
    got = gta.wind_chill_temperature([t + 273.15], [v / 3.6])[0].as_py()
    assert got == pytest.approx(expected + 273.15)
    assert expected == pytest.approx(-17.9, abs=0.1)


def test_wind_chill_domain_nulls_and_nan():
    nan = float("nan")
    t = [283.15, 283.16, 270.0, 270.0, 270.0, None, nan, 270.0, 270.0]
    v = [5.0, 5.0, 4.8 / 3.6, 1.0, 5.0, 5.0, 5.0, None, nan]
    out = gta.wind_chill_temperature(t, v).to_pylist()
    assert out[0] is not None  # 10 degC is in
    assert out[1] is None  # above 10 degC
    assert out[2] is None  # 4.8 km/h is out (strictly greater)
    assert out[3] is None  # calm
    assert out[4] is not None and out[4] < 270.0
    assert out[5:] == [None] * 4
    with pytest.raises(ValueError, match="different lengths"):
        gta.wind_chill_temperature([270.0], [1.0, 2.0])


def test_heat_index_nws_chart_values():
    # NWS chart (degF, %): 80/40 -> 80; 90/60 -> 100; 96/65 -> 121; 100/40 -> 109
    cases = [(80, 40, 80), (90, 60, 100), (96, 65, 121), (100, 40, 109)]
    out = gta.heat_index_temperature(
        [kelvin_of_f(t) for t, _, _ in cases], [r for _, r, _ in cases]
    ).to_pylist()
    for got, (_, _, chart) in zip(out, cases):
        assert round(f_of_kelvin(got)) == chart


def test_heat_index_branches_match_the_independent_algorithm():
    cases = [
        (50, 50),  # simple formula (cold)
        (75, 90),  # simple formula, mean below 80
        (79, 80),  # simple, just below the threshold
        (95, 8),  # low humidity adjustment
        (112, 5),  # low humidity adjustment at the upper bound
        (113, 5),  # outside the adjustment's temperature range
        (84, 95),  # high humidity adjustment
        (80, 100),  # high humidity at the lower bound
        (87, 90),  # high humidity at the upper bound
        (88, 90),  # outside the adjustment's range
        (105, 50),  # plain regression
    ]
    out = gta.heat_index_temperature(
        [kelvin_of_f(t) for t, _ in cases], [r for _, r in cases]
    ).to_pylist()
    for got, (t, r) in zip(out, cases):
        assert f_of_kelvin(got) == pytest.approx(nws_heat_index(t, r), abs=1e-9)
    # the adjustments change the regression
    plain = nws_heat_index(95, 8)
    assert (
        plain < 90
    )  # dry heat feels cooler than the temperature plus the humidity term
    # defined (not null) in the cold
    assert gta.heat_index_temperature([250.0], [50.0])[0].as_py() is not None


def test_heat_index_nulls_and_nan():
    nan = float("nan")
    out = gta.heat_index_temperature([None, nan, 300.0, 300.0], [50.0, 50.0, None, nan])
    assert out.to_pylist() == [None] * 4
    with pytest.raises(ValueError, match="different lengths"):
        gta.heat_index_temperature([300.0], [50.0, 60.0])


def test_wind_chill_of_a_table_and_degc_and_speed_variant():
    table = pa.concat_tables(
        [
            field("2t", [-10.0, 15.0], level=2),
            field("10u", [3.0, 3.0], level=10),
            field("10v", [4.0, 4.0], level=10),
        ]
    )
    out = gta.wind_chill(table, temperature_units="degC")
    assert out["level"].to_pylist() == [2, 2]  # the columns of the temperature
    assert "wind_chill" in out.column_names and "Values" not in out.column_names
    expected = gta.wind_chill_temperature([263.15], [5.0])[0].as_py()
    assert out["wind_chill"][0].as_py() == pytest.approx(expected)
    assert out["wind_chill"][1].as_py() is None  # 15 degC
    speed = pa.concat_tables(
        [
            field("2t", [263.15, 288.15]),
            field("10si", [5.0, 5.0], level=10),
        ]
    )
    out = gta.wind_chill(speed, wind_speed="10si")
    assert out["wind_chill"][0].as_py() == pytest.approx(expected)
    assert out["wind_chill"][1].as_py() is None
    # u and v are not needed with wind_speed, and the speed is not needed without
    with pytest.raises(ValueError, match="have no 10u, 10v"):
        gta.wind_chill(speed)


def test_wind_chill_surface_level_wind():
    table = pa.concat_tables(
        [
            field("2t", [263.15]),
            field("10u", [3.0], level=0, level_type="surface"),
            field("10v", [4.0], level=0, level_type="surface"),
        ]
    )
    assert gta.wind_chill(table)["wind_chill"][0].as_py() is not None


def test_heat_index_of_a_table_and_dewpoint_variant():
    table = pa.concat_tables([field("2t", [305.0, 250.0]), field("2r", [55.0, 40.0])])
    out = gta.heat_index(table)
    assert out.num_rows == 2
    assert out["heat_index"][1].as_py() is not None
    assert out["heat_index"][0].as_py() == pytest.approx(
        gta.heat_index_temperature([305.0], [55.0])[0].as_py()
    )
    # degC
    c = pa.concat_tables([field("2t", [31.85]), field("2r", [55.0])])
    assert gta.heat_index(c, temperature_units="degC")["heat_index"][
        0
    ].as_py() == pytest.approx(gta.heat_index_temperature([305.0], [55.0])[0].as_py())
    td = pa.concat_tables([field("2t", [305.0]), field("2d", [295.0])])
    rh = gta.relative_humidity_from_dewpoint([305.0], [295.0])
    got = gta.heat_index(td, dewpoint="2d")["heat_index"][0].as_py()
    assert got == pytest.approx(gta.heat_index_temperature([305.0], rh)[0].as_py())
    with pytest.raises(ValueError, match="have no 2r"):
        gta.heat_index(td)


def test_wind_chill_and_heat_index_of_gefs_match_the_maths():
    table = gta.open(GEFS).where(variable=["2t", "2r", "10u", "10v"]).to_table()

    def values(name):
        rows = table.filter(pc.equal(table["shortName"], name))
        return rows["Values"].combine_chunks()

    out = gta.wind_chill(gta.open(GEFS))
    speed = pc.sqrt(
        pc.add(
            pc.multiply(values("10u"), values("10u")),
            pc.multiply(values("10v"), values("10v")),
        )
    )
    expected = gta.wind_chill_temperature(values("2t"), speed)
    assert out.num_rows == 259920
    assert out["wind_chill"].combine_chunks().equals(expected)
    assert out["member"].unique().to_pylist() == [1]
    assert (
        pc.count(expected).as_py() > 0
        and pc.count(expected, mode="only_null").as_py() > 0
    )

    hi = gta.heat_index(gta.open(GEFS))
    expected = gta.heat_index_temperature(values("2t"), values("2r"))
    assert hi.num_rows == 259920
    assert hi["heat_index"].combine_chunks().equals(expected)


def test_wind_chill_and_heat_index_stream_and_match_table_source():
    parts = list(gta.wind_chill_fields(gta.open(GEFS)))
    assert len(parts) == 1
    table = gta.open(GEFS).where(variable=["2t", "10u", "10v"]).to_table()
    key = [("Latitudes", "ascending"), ("Longitudes", "ascending")]
    from_table = gta.wind_chill(table)
    assert (
        pa.concat_tables(parts)
        .drop_columns(["member"])
        .sort_by(key)
        .equals(from_table.sort_by(key))
    )
    parts = list(gta.heat_index_fields(gta.open(GEFS)))
    assert len(parts) == 1 and "heat_index" in parts[0].column_names
    assert gta.heat_index(gta.open(GEFS)).num_rows == parts[0].num_rows


def test_wind_chill_and_heat_index_argument_errors():
    table = pa.concat_tables(
        [
            field("2t", [270.0]),
            field("10u", [3.0], level=10),
            field("10v", [4.0], level=10),
        ]
    )
    with pytest.raises(ValueError, match="temperature_units"):
        gta.wind_chill(table, temperature_units="F")
    with pytest.raises(ValueError, match="temperature_units"):
        gta.heat_index(table, temperature_units="F")
    with pytest.raises(ValueError, match="different"):
        gta.wind_chill(table, "10u", "10u", "10v")
    with pytest.raises(ValueError, match="different"):
        gta.heat_index(table, "2t", "2t")
    with pytest.raises(ValueError, match="no '2t', '10u', '10v'"):
        gta.wind_chill(field("x", [1.0]))
    with pytest.raises(ValueError, match="no '2t', '2r'"):
        gta.heat_index(field("x", [1.0]))


# ---------------------------------------------------------------------------------------------------------------------
# Apparent temperature, mixing ratio, potential and equivalent potential temperature

EPS = 287.0597 / 461.5250


def bom_apparent_temperature(t_c, rh, speed):
    """Steadman (1994) as the Australian Bureau of Meteorology writes it, with its own vapour pressure."""
    e = rh / 100 * 6.105 * math.exp(17.27 * t_c / (237.7 + t_c))
    return t_c + 0.33 * e - 0.70 * speed - 4.00


def bolton_theta_e(t, td, p_pa):
    """Bolton (1980) eq. 39 with eq. 15, on scalars, with the module's vapour pressure."""
    e = gta.saturation_vapour_pressure([td])[0].as_py()
    r = 1000 * EPS * e / (p_pa - e)  # g kg-1
    t_l = 1 / (1 / (td - 56) + math.log(t / td) / 800) + 56
    return (
        t
        * (100000 / p_pa) ** (0.2854 * (1 - 0.28e-3 * r))
        * math.exp((3.376 / t_l - 0.00254) * r * (1 + 0.81e-3 * r))
    )


def test_apparent_temperature_steadman_is_the_bom_formula():
    t_c = [-5.0, 10.0, 25.0, 35.0]
    rh = [80.0, 30.0, 50.0, 90.0]
    speed = [8.0, 0.0, 5.0, 1.0]
    got = gta.apparent_temperature_from(
        [c + 273.15 for c in t_c], rh, speed
    ).to_pylist()
    # the same with the BoM's es: 0.5 % in es is up to 0.12 K (saturated air at 40 degC), here less
    for g, c, r, v in zip(got, t_c, rh, speed):
        assert g - 273.15 == pytest.approx(bom_apparent_temperature(c, r, v), abs=0.12)
    # exactly the formula with the module's es
    es = gta.saturation_vapour_pressure([298.15])[0].as_py() / 100
    assert gta.apparent_temperature_from([298.15], [50.0], [5.0])[
        0
    ].as_py() == pytest.approx(298.15 + 0.33 * 0.5 * es - 0.70 * 5.0 - 4.0)
    # defined everywhere, null only for null or NaN
    out = gta.apparent_temperature_from(
        [250.0, None, 300.0, 300.0],
        [10.0, 50.0, None, 50.0],
        [0.0, 1.0, 1.0, float("nan")],
    ).to_pylist()
    assert out[0] is not None and out[1:] == [None, None, None]


def test_apparent_temperature_nws_branches():
    f50, f80 = kelvin_of_f(50), kelvin_of_f(80)
    t = [f50, f50 - 0.1, f50, f50 + 0.5, 290.0, f80, f80 + 5, 250.0, 250.0]
    rh = [50.0, 50.0, 50.0, 50.0, 50.0, 40.0, 70.0, 50.0, 50.0]
    v = [5.0, 5.0, 3 * MPH, 5.0, 5.0, 5.0, 0.0, 10.0, 1.0]
    got = gta.apparent_temperature_from(t, rh, v, method="nws").to_pylist()
    chill = gta.wind_chill_temperature(t, v).to_pylist()
    index = gta.heat_index_temperature(t, rh).to_pylist()
    assert got[0] == pytest.approx(chill[0])  # 50 degF and above 3 mph: wind chill
    assert got[1] == pytest.approx(chill[1])
    assert got[2] == t[2]  # exactly 3 mph: the temperature
    assert got[3] == t[3] and got[4] == t[4]  # between 50 and 80 degF: the temperature
    assert got[5] == pytest.approx(
        index[5]
    )  # from 80 degF: heat index, whatever the wind
    assert got[6] == pytest.approx(index[6])
    assert got[7] == pytest.approx(chill[7]) and got[7] < 250.0
    assert got[8] == 250.0  # cold but nearly calm
    # null or NaN input
    assert gta.apparent_temperature_from(
        [250.0, 290.0, 300.0],
        [None, 50.0, 50.0],
        [5.0, None, float("nan")],
        method="nws",
    ).to_pylist() == [None, None, None]
    with pytest.raises(ValueError, match="method"):
        gta.apparent_temperature_from([280.0], [50.0], [1.0], method="bom")
    with pytest.raises(ValueError, match="lengths"):
        gta.apparent_temperature_from([280.0, 281.0], [50.0], [1.0, 2.0])
    with pytest.raises(ValueError, match="lengths"):
        gta.apparent_temperature_from([280.0], [50.0], [1.0, 2.0])


def test_mixing_ratio_and_specific_humidity():
    q = [0.0, 0.01, 0.02, 0.5]
    w = gta.mixing_ratio_from_specific_humidity(q).to_pylist()
    assert w == pytest.approx([0.0, 0.01 / 0.99, 0.02 / 0.98, 1.0])
    assert gta.specific_humidity_from_mixing_ratio(w).to_pylist() == pytest.approx(q)
    # the vapour pressure of q is that of w: e = w p / (eps + w)
    p, qq = 90000.0, 0.008
    ww = gta.mixing_ratio_from_specific_humidity([qq])[0].as_py()
    assert gta.vapour_pressure_from_specific_humidity([qq], [p])[
        0
    ].as_py() == pytest.approx(ww * p / (EPS + ww))
    # q >= 1 and w <= -1 are unphysical: null; so are null and NaN
    nan = float("nan")
    assert gta.mixing_ratio_from_specific_humidity([1.0, 1.5, None, nan, -0.001]).to_pylist() == [
        None, None, None, None, pytest.approx(-0.001 / 1.001),
    ]  # fmt: skip
    assert (
        gta.specific_humidity_from_mixing_ratio([-1.0, -2.0, None, nan]).to_pylist()
        == [None] * 4
    )


def test_potential_temperature_from():
    got = gta.potential_temperature_from(
        [300.0, 250.0, 280.0, 280.0, None, 280.0, 280.0],
        [50000.0, 100000.0, 85000.0, 0.0, 85000.0, -1.0, float("nan")],
    ).to_pylist()
    assert got[0] == pytest.approx(300.0 * 2 ** (2 / 7))  # 365.7 K
    assert got[1] == 250.0  # at 1000 hPa
    assert got[2] == pytest.approx(280.0 * (100000 / 85000) ** (2 / 7))
    assert got[3:] == [None] * 4
    with pytest.raises(ValueError, match="lengths"):
        gta.potential_temperature_from([280.0], [1e5, 1e5])


def test_equivalent_potential_temperature_from():
    t, td, p = (
        [300.0, 285.0, 270.0, 300.0],
        [295.0, 280.0, 260.0, 300.0],
        [100000.0, 85000.0, 70000.0, 100000.0],
    )
    got = gta.equivalent_potential_temperature_from(t, td, p).to_pylist()
    assert got == pytest.approx([bolton_theta_e(*x) for x in zip(t, td, p)], rel=1e-12)
    theta = gta.potential_temperature_from(t, p).to_pylist()
    assert all(g > h for g, h in zip(got, theta))  # latent heat raises it
    assert 335.0 < got[0] < 365.0  # a warm humid surface layer: about 350 K
    # drier air at the same T and p has a lower theta_e
    lower = gta.equivalent_potential_temperature_from([300.0], [280.0], [100000.0])[
        0
    ].as_py()
    assert theta[0] < lower < got[0]
    # null for null, NaN, p below the vapour pressure, dewpoint of dry air
    assert gta.equivalent_potential_temperature_from(
        [300.0, None, 300.0, 300.0, 300.0], [290.0, 290.0, None, 290.0, 290.0],
        [1e5, 1e5, 1e5, float("nan"), 1000.0],
    ).to_pylist()[1:] == [None] * 4  # fmt: skip
    with pytest.raises(ValueError, match="lengths"):
        gta.equivalent_potential_temperature_from([300.0], [290.0, 290.0], [1e5])


def test_apparent_temperature_of_a_table():
    table = pa.concat_tables(
        [
            field("2t", [303.0, 270.0, None, 290.0]),
            field("2r", [60.0, 80.0, 50.0, 50.0]),
            field("10u", [3.0, 3.0, 3.0, 3.0], level=10),
            field("10v", [4.0, 4.0, 4.0, None], level=10),
        ]
    )
    out = gta.apparent_temperature(table)
    assert out.column_names == [
        "step", "startStep", "level", "typeOfLevel", "datetime", "Latitudes", "Longitudes", "apparent_temperature",
    ]  # fmt: skip
    assert out["level"].to_pylist() == [2] * 4
    expected = gta.apparent_temperature_from(
        [303.0, 270.0, None, 290.0], [60.0, 80.0, 50.0, 50.0], [5.0] * 4
    ).to_pylist()
    got = out["apparent_temperature"].to_pylist()
    assert got[:2] == pytest.approx(expected[:2]) and got[2:] == [None, None]
    nws = gta.apparent_temperature(table, method="nws")[
        "apparent_temperature"
    ].to_pylist()
    assert nws[1] == pytest.approx(
        gta.wind_chill_temperature([270.0], [5.0])[0].as_py()
    )
    assert nws[0] == pytest.approx(
        gta.heat_index_temperature([303.0], [60.0])[0].as_py()
    )
    assert nws[2:] == [None, None]
    # degC, and a speed field in place of u and v
    c = pa.concat_tables(
        [field("2t", [29.85]), field("2r", [60.0]), field("10si", [5.0], level=10)]
    )
    assert gta.apparent_temperature(c, wind_speed="10si", temperature_units="degC")[
        "apparent_temperature"
    ][0].as_py() == pytest.approx(expected[0], abs=1e-9)
    with pytest.raises(ValueError, match="have no 10u, 10v"):
        gta.apparent_temperature(c)


def test_apparent_temperature_from_a_dewpoint():
    table = pa.concat_tables(
        [
            field("2t", [300.0]),
            field("2d", [292.0]),
            field("10si", [2.0], level=10),
        ]
    )
    rh = gta.relative_humidity_from_dewpoint([300.0], [292.0])
    for method in ("steadman", "nws"):
        got = gta.apparent_temperature(
            table, dewpoint="2d", wind_speed="10si", method=method
        )
        want = gta.apparent_temperature_from([300.0], rh, [2.0], method=method)
        assert got["apparent_temperature"][0].as_py() == pytest.approx(want[0].as_py())
    with pytest.raises(ValueError, match="have no 2r"):
        gta.apparent_temperature(
            table, wind_speed="10si"
        )  # the dewpoint is not used by default


def test_potential_temperature_of_a_table():
    table = pa.concat_tables(
        [
            field("t", [280.0, None], level=850, level_type="isobaricInhPa"),
            field("t", [250.0, 255.0], level=300, level_type="isobaricInhPa"),
        ]
    )
    out = gta.potential_temperature(table)
    by_level = {}
    for row in out.to_pylist():
        by_level.setdefault(row["level"], []).append(row["potential_temperature"])
    assert by_level[850] == [pytest.approx(280.0 * (1000 / 850) ** (2 / 7)), None]
    assert by_level[300] == pytest.approx(
        [250.0 * (1000 / 300) ** (2 / 7), 255.0 * (1000 / 300) ** (2 / 7)]
    )
    # Pa levels, and Zarr-like level names with pressure_units
    pa_levels = pa.concat_tables(
        [field("t", [250.0], level=30000, level_type="isobaricInPa")]
    )
    assert gta.potential_temperature(pa_levels)["potential_temperature"][
        0
    ].as_py() == pytest.approx(by_level[300][0])
    plain = field("t", [250.0], level=300, level_type="hybrid")
    assert gta.potential_temperature(plain, pressure_units="hPa")[
        "potential_temperature"
    ][0].as_py() == pytest.approx(by_level[300][0])
    with pytest.raises(ValueError, match="pressure levels"):
        gta.potential_temperature(plain)
    # degC, and the surface pressure of another level, in hPa
    sp = pa.concat_tables(
        [field("2t", [10.0]), field("sp", [1000.0], level=0, level_type="surface")]
    )
    got = gta.potential_temperature(
        sp, "2t", pressure="sp", temperature_units="degC", pressure_units="hPa"
    )
    assert got["potential_temperature"][0].as_py() == pytest.approx(283.15)
    assert got["level"].to_pylist() == [2]


def test_equivalent_potential_temperature_of_a_table_every_humidity():
    t, p, td = 288.0, 85000.0, 280.0
    rh = gta.relative_humidity_from_dewpoint([t], [td])[0].as_py()
    es = gta.saturation_vapour_pressure([td])[0].as_py()
    q = EPS * es / (p - (1 - EPS) * es)
    want = bolton_theta_e(t, td, p)

    def run(*fields, **kwargs):
        return gta.equivalent_potential_temperature(
            pa.concat_tables(list(fields)), **kwargs
        )["equivalent_potential_temperature"][0].as_py()

    kw = dict(level=850, level_type="isobaricInhPa")
    assert run(field("t", [t], **kw), field("r", [rh], **kw)) == pytest.approx(
        want, abs=1e-6
    )
    assert run(
        field("t", [t], **kw), field("d", [td], **kw), dewpoint="d"
    ) == pytest.approx(want)
    assert run(
        field("t", [t], **kw), field("q", [q], **kw), specific_humidity="q"
    ) == pytest.approx(want, abs=1e-6)
    # a surface pressure goes with 2 m fields
    surface = (
        field("2t", [t]),
        field("2d", [td]),
        field("sp", [p], level=0, level_type="surface"),
    )
    got = run(*surface, temperature="2t", dewpoint="2d", pressure="sp")
    assert got == pytest.approx(want)
    # the humidity is the relative humidity over the phase asked: over a mixture with ice (below 0 degC) the same
    # percentage is less vapour, so a lower theta_e
    args = (field("t", [265.0], **kw), field("r", [80.0], **kw))
    assert run(*args, phase="mixed") < run(*args, phase="water")
    assert run(*args, phase="mixed") == pytest.approx(
        bolton_theta_e(
            265.0,
            gta.dewpoint_from_relative_humidity([265.0], [80.0], phase="mixed")[
                0
            ].as_py(),
            85000.0,
        )
    )


def test_equivalent_potential_temperature_argument_errors():
    table = pa.concat_tables(
        [
            field("t", [280.0], level=850, level_type="isobaricInhPa"),
            field("r", [50.0], level=850, level_type="isobaricInhPa"),
        ]
    )
    with pytest.raises(ValueError, match="only one of dewpoint and specific_humidity"):
        gta.equivalent_potential_temperature(table, dewpoint="d", specific_humidity="q")
    with pytest.raises(ValueError, match="phase"):
        gta.equivalent_potential_temperature(table, phase="steam")
    with pytest.raises(ValueError, match="temperature_units"):
        gta.potential_temperature(table, temperature_units="F")
    with pytest.raises(ValueError, match="pressure_units"):
        gta.potential_temperature(table, pressure_units="bar")
    with pytest.raises(ValueError, match="method"):
        gta.apparent_temperature(table, method="bom")
    with pytest.raises(ValueError, match="have no q"):
        gta.equivalent_potential_temperature(table, specific_humidity="q")
    with pytest.raises(ValueError, match="different"):
        gta.potential_temperature(table, "t", pressure="t")
    with pytest.raises(ValueError, match="no 't'"):
        gta.potential_temperature(field("x", [1.0]))


def test_missing_values_give_null_in_the_new_variables():
    # no GRIB fixture holds matching thermo fields with a bitmap, so the missing points are nulls of a table
    # (as `to_table` returns a bitmap's missing values)
    kw = dict(level=850, level_type="isobaricInhPa")
    table = pa.concat_tables(
        [field("t", [280.0, None, 282.0], **kw), field("r", [60.0, 60.0, None], **kw)]
    )
    out = gta.equivalent_potential_temperature(table)[
        "equivalent_potential_temperature"
    ].to_pylist()
    assert out[0] is not None and out[1:] == [None, None]
    assert (
        gta.potential_temperature(table)["potential_temperature"].to_pylist()[1] is None
    )
    hot = pa.concat_tables(
        [
            field("2t", [300.0, None, 300.0]),
            field("2r", [50.0, 50.0, None]),
            field("10si", [3.0] * 3, level=10),
        ]
    )
    for method in ("steadman", "nws"):
        got = gta.apparent_temperature(hot, wind_speed="10si", method=method)[
            "apparent_temperature"
        ].to_pylist()
        assert got[0] is not None and got[1:] == [None, None]


# GEFS: 10 pressure levels of t, r and 2t, 2r, 10u, 10v at one time, member 1


def gefs_values(table, name, level=None):
    rows = table.filter(pc.equal(table["shortName"], name))
    if level is not None:
        rows = rows.filter(pc.equal(rows["level"], level))
    return rows["Values"].combine_chunks()


def test_new_variables_of_gefs_match_the_maths():
    table = (
        gta.open(GEFS).where(variable=["t", "r", "2t", "2r", "10u", "10v"]).to_table()
    )
    speed = pc.sqrt(
        pc.add(
            pc.multiply(gefs_values(table, "10u"), gefs_values(table, "10u")),
            pc.multiply(gefs_values(table, "10v"), gefs_values(table, "10v")),
        )
    )
    for method in ("steadman", "nws"):
        out = gta.apparent_temperature(gta.open(GEFS), method=method)
        expected = gta.apparent_temperature_from(
            gefs_values(table, "2t"), gefs_values(table, "2r"), speed, method=method
        )
        assert out.num_rows == 259920
        assert out["apparent_temperature"].combine_chunks().equals(expected)
    out = gta.potential_temperature(gta.open(GEFS))
    assert out.num_rows == 10 * 259920
    for level in (1000, 500, 10):
        rows = out.filter(pc.equal(out["level"], level))
        expected = gta.potential_temperature_from(
            gefs_values(table, "t", level), pa.array([level * 100.0] * 259920)
        )
        assert rows["potential_temperature"].combine_chunks().equals(expected)
    out = gta.equivalent_potential_temperature(gta.open(GEFS), phase="mixed")
    assert out.num_rows == 10 * 259920
    for level in (1000, 500):
        rows = out.filter(pc.equal(out["level"], level))
        t, rh = gefs_values(table, "t", level), gefs_values(table, "r", level)
        td = gta.dewpoint_from_relative_humidity(t, rh, phase="mixed")
        expected = gta.equivalent_potential_temperature_from(
            t, td, pa.array([level * 100.0] * 259920)
        )
        # where r is 0 (GEFS has some) there is no dewpoint: theta_e is that of dry air
        dry_theta = pc.multiply(t, (1000.0 / level) ** 0.2854)
        expected = pc.if_else(pc.less_equal(rh, 0.0), dry_theta, expected)
        assert (
            rows["equivalent_potential_temperature"].combine_chunks().equals(expected)
        )
        valid = rows["equivalent_potential_temperature"].drop_null()
        assert len(valid) > 0.9 * 259920
        assert pc.min(valid).as_py() > 200.0  # K


def test_new_variables_stream_and_match_table_source():
    key = [
        ("Latitudes", "ascending"),
        ("Longitudes", "ascending"),
        ("level", "ascending"),
    ]
    table = gta.open(GEFS).where(variable=["t", "r"]).to_table()
    for table_function, fields_function, extra in (
        (gta.potential_temperature, gta.potential_temperature_fields, ()),
        (
            gta.equivalent_potential_temperature,
            gta.equivalent_potential_temperature_fields,
            ("r",),
        ),
    ):
        parts = list(fields_function(gta.open(GEFS)))
        assert len(parts) == 10  # one table per level
        from_table = table_function(table)
        assert (
            pa.concat_tables(parts)
            .drop_columns(["member"])
            .sort_by(key)
            .equals(from_table.sort_by(key))
        )
    parts = list(gta.apparent_temperature_fields(gta.open(GEFS)))
    assert len(parts) == 1 and "apparent_temperature" in parts[0].column_names
    assert parts[0].num_rows == 259920


# ---------------------------------------------------------------------------------------------------------------------
# MetPy cross-check (dev only: MetPy is not a dependency, the tests skip without it)


def metpy_grid():
    np = pytest.importorskip("numpy")
    t, rh = np.meshgrid(
        np.arange(250.0, 316.0, 2.5), [5.0, 20.0, 40.0, 60.0, 80.0, 95.0]
    )
    return np, t.ravel(), rh.ravel()


def maxdiff(np, got, expected):
    got = np.array(got.to_pylist(), dtype=float)
    expected = np.ma.filled(
        np.ma.masked_invalid(np.ma.asarray(expected, dtype=float)), np.nan
    )
    assert (np.isnan(got) == np.isnan(expected)).all()
    return np.nanmax(np.abs(got - expected))


def test_metpy_humidity_conversions():
    metpy = pytest.importorskip("metpy.calc")
    units = pytest.importorskip("metpy.units").units
    np, t, rh = metpy_grid()
    # MetPy's saturation vapour pressure is Bolton's (1980) fit, ours the IFS's Buck (1981): 0.5 % apart at most.
    # Dewpoints differ by 0.14 K at most (observed) on this grid of -23 to +42 degC and 5 to 95 %, RH by 0.2 % points
    td = metpy.dewpoint_from_relative_humidity(t * units.K, rh * units.percent).m_as(
        "K"
    )
    assert maxdiff(np, gta.dewpoint_from_relative_humidity(t, rh), td) < 0.2
    td = t - np.linspace(0.0, 30.0, len(t))
    expected = metpy.relative_humidity_from_dewpoint(t * units.K, td * units.K).m_as(
        "percent"
    )
    assert maxdiff(np, gta.relative_humidity_from_dewpoint(t, td), expected) < 0.3
    # the mixing ratio is the same formula: exact
    q = np.linspace(0.0, 0.04, 41)
    w = metpy.mixing_ratio_from_specific_humidity(q * units("kg/kg")).m
    assert maxdiff(np, gta.mixing_ratio_from_specific_humidity(q), w) < 1e-15
    back = metpy.specific_humidity_from_mixing_ratio(w * units("kg/kg")).m
    assert maxdiff(np, gta.specific_humidity_from_mixing_ratio(w), back) < 1e-15


def test_metpy_potential_and_equivalent_potential_temperature():
    metpy = pytest.importorskip("metpy.calc")
    units = pytest.importorskip("metpy.units").units
    np = pytest.importorskip("numpy")
    # kappa = 2/7 is MetPy's Rd / Cp to 1e-13
    p, t = np.linspace(10000.0, 101325.0, 60), np.linspace(200.0, 310.0, 60)
    expected = metpy.potential_temperature(p * units.Pa, t * units.K).to("K").m
    assert maxdiff(np, gta.potential_temperature_from(t, p), expected) < 1e-9
    # theta_e: MetPy uses Bolton's eq. 43 (a closer fit than eq. 39, which is used here) and his es. A grid of
    # realistic soundings, the temperature falling with height from 300 K at 1000 hPa to 260 K at 500 hPa, 10 to
    # 100 % relative humidity: 0.1 K at most (observed 0.07 K). Bolton's accuracy claim for eq. 39 is 0.3 K. The difference grows for hot saturated air at 500 hPa (1 K at 300 K, 11 K at 310 K).
    rows = [
        (t0 + offset, r, pressure)
        for pressure, t0 in (
            (100000.0, 300.0),
            (92500.0, 295.0),
            (85000.0, 290.0),
            (70000.0, 280.0),
            (50000.0, 260.0),
        )
        for offset in range(-30, 1, 5)
        for r in (10.0, 30.0, 60.0, 90.0, 100.0)
    ]
    t, rh, p = (np.array(c) for c in zip(*rows))
    td = gta.dewpoint_from_relative_humidity(t, rh)
    expected = (
        metpy.equivalent_potential_temperature(
            p * units.Pa, t * units.K, np.array(td.to_pylist()) * units.K
        )
        .to("K")
        .m
    )
    assert (
        maxdiff(np, gta.equivalent_potential_temperature_from(t, td, p), expected)
        < 0.15
    )


def test_metpy_heat_index_wind_chill_and_apparent_temperature():
    metpy = pytest.importorskip("metpy.calc")
    units = pytest.importorskip("metpy.units").units
    np = pytest.importorskip("numpy")
    # wind chill: the same formula and domain (observed difference 6e-14 K)
    t, v = np.meshgrid(np.arange(240.0, 290.0, 1.0), np.linspace(0.5, 20.0, 40))
    t, v = t.ravel(), v.ravel()
    expected = metpy.windchill(t * units.K, v * units("m/s"), mask_undefined=True).m_as(
        "K"
    )
    assert maxdiff(np, gta.wind_chill_temperature(t, v), expected) < 1e-9
    # heat index: MetPy switches from the simple to the regression formula by "a < 79 degF" and the NWS by the
    # mean with T reaching 80 degF, so they differ by up to 0.67 K for 299 to 300.5 K; from 301 K they agree to 1e-12
    t, rh = np.meshgrid(np.arange(301.0, 320.0, 0.5), np.linspace(0.0, 100.0, 21))
    t, rh = t.ravel(), rh.ravel()
    expected = metpy.heat_index(t * units.K, rh * units.percent).to("K").m
    assert maxdiff(np, gta.heat_index_temperature(t, rh), expected) < 1e-9
    # apparent temperature: MetPy's is the NWS one (wind chill, else heat index, else masked or, with
    # mask_undefined=False, the temperature). Same away from the 80 degF switch of the heat index (above)
    t, rh, v = np.meshgrid(
        np.concatenate([np.arange(250.0, 299.0, 1.0), np.arange(301.0, 316.0, 1.0)]),
        [5.0, 30.0, 60.0, 90.0],
        [0.5, 1.3, 1.4, 3.0, 10.0],
    )
    t, rh, v = t.ravel(), rh.ravel(), v.ravel()
    expected = (
        metpy.apparent_temperature(
            t * units.K, rh * units.percent, v * units("m/s"), mask_undefined=False
        )
        .to("K")
        .m
    )
    assert (
        maxdiff(np, gta.apparent_temperature_from(t, rh, v, method="nws"), expected)
        < 1e-9
    )


def test_equivalent_potential_temperature_of_dry_air_is_bolton_with_no_vapour():
    # q of 0 or slightly negative (model output aloft), and a relative humidity of 0: r = 0 in equation 39
    t, p = 220.0, 20000.0
    expected = t * (1000.0 / 200.0) ** 0.2854
    levels = pa.concat_tables(
        [
            field("t", [t, t, t], level=200, level_type="isobaricInhPa"),
            field("q", [0.0, -1e-7, None], level=200, level_type="isobaricInhPa"),
        ]
    )
    out = gta.equivalent_potential_temperature(levels, specific_humidity="q")
    assert out["equivalent_potential_temperature"].to_pylist()[:2] == pytest.approx(
        [expected, expected]
    )
    assert out["equivalent_potential_temperature"][2].as_py() is None
    rh = pa.concat_tables(
        [
            field("t", [t], level=200, level_type="isobaricInhPa"),
            field("r", [0.0], level=200, level_type="isobaricInhPa"),
        ]
    )
    out = gta.equivalent_potential_temperature(rh)
    assert out["equivalent_potential_temperature"][0].as_py() == pytest.approx(expected)
    # continuous with a very small humidity
    tiny = gta.equivalent_potential_temperature_from([t], [150.0], [p])[0].as_py()
    assert tiny == pytest.approx(expected, rel=1e-6)
