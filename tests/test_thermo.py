"""Relative humidity and dewpoint (#54): the maths, tables and readers."""

import itertools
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
