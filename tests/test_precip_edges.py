"""Edge cases of `precip_type` and `snow_depth` (#66), beyond tests/test_precip.py."""

import itertools
import math
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.compute as pc
import pytest

import gribtoarrow as gta

TESTS = Path(__file__).resolve().parent
GEFS = TESTS / "gep01.t00z.pgrb2a.0p50.f003"
T0 = datetime(2023, 12, 8, 3)

_IDS = itertools.count(10_000)


def field(name, values, *, step=3, start=0, pid=1, level=0, level_type="surface", time=T0):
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


def with_member(table, member):
    return table.append_column("member", pa.array([member] * table.num_rows, pa.int64()))


def types(table):
    return table["precip_type"].to_pylist()


ZERO = [0.0]


# ---------------------------------------------------------------------------------------------------------------------
# 1. Fractional flags and threshold


def test_flag_exactly_at_threshold_is_set():
    out = gta.precip_type(flags([0.5], ZERO, ZERO, ZERO))
    assert types(out) == [1]


def test_flag_just_below_threshold_is_not_set():
    out = gta.precip_type(flags([0.49], ZERO, ZERO, ZERO))
    assert types(out) == [0]


def test_threshold_03_boundary():
    out = gta.precip_type(flags([0.3, 0.29], [0.0, 0.0], [0.0, 0.0], [0.0, 0.0]), threshold=0.3)
    assert types(out) == [1, 0]


def test_threshold_055_boundary():
    out = gta.precip_type(flags([0.55, 0.54], [0.0, 0.0], [0.0, 0.0], [0.0, 0.0]), threshold=0.55)
    assert types(out) == [1, 0]


def test_threshold_one_is_allowed():
    out = gta.precip_type(flags([1.0, 0.99], [0.0, 0.0], [0.0, 0.0], [0.0, 0.0]), threshold=1.0)
    assert types(out) == [1, 0]


@pytest.mark.parametrize("bad", [0, 0.0, -0.1, 1.5, True, False, "0.5", float("nan")])
def test_threshold_out_of_range_or_wrong_type_raises(bad):
    with pytest.raises(ValueError, match="threshold"):
        gta.precip_type(flags([1], ZERO, ZERO, ZERO), threshold=bad)  # type: ignore[arg-type]


def test_rain_and_snow_both_exactly_half_snow_wins_and_mixture_gives_7():
    # both flags at the threshold: both set, so snow is the more severe of the two; with mixture, 7
    assert types(gta.precip_type(flags([0.5], [0.5], ZERO, ZERO))) == [5]
    assert types(gta.precip_type(flags([0.5], [0.5], ZERO, ZERO), mixture=True)) == [7]


# ---------------------------------------------------------------------------------------------------------------------
# 2. Two or more flags set


@pytest.mark.parametrize(
    "rain,snow,frzr,icep,want",
    [
        ([1], [1], [0], [0], 5),  # rain + snow
        ([0], [1], [0], [1], 8),  # snow + ice pellets
        ([0], [0], [1], [1], 3),  # ice pellets + freezing rain
        ([1], [0], [1], [0], 3),  # rain + freezing rain
    ],
)
def test_pairs_of_flags(rain, snow, frzr, icep, want):
    assert types(gta.precip_type(flags(rain, snow, frzr, icep))) == [want]
    assert types(gta.precip_type(flags(rain, snow, frzr, icep), mixture=True)) == [
        7 if (want == 5 and rain == [1]) else want
    ]


def test_all_four_flags_with_and_without_mixture():
    assert types(gta.precip_type(flags([1], [1], [1], [1]))) == [3]
    assert types(gta.precip_type(flags([1], [1], [1], [1]), mixture=True)) == [3]


def test_mixture_rain_snow_freezing_rain_gives_3():
    assert types(gta.precip_type(flags([1], [1], [1], [0]), mixture=True)) == [3]


def test_mixture_rain_snow_ice_pellets_gives_8():
    assert types(gta.precip_type(flags([1], [1], [0], [1]), mixture=True)) == [8]


# ---------------------------------------------------------------------------------------------------------------------
# 3. Missing flags


def test_nan_in_snow_among_zeros_gives_null():
    out = gta.precip_type(flags([0.0, 0.0], [float("nan"), 1.0], ZERO * 2, ZERO * 2))
    assert types(out) == [None, 5]
    assert out["precip_type_name"].to_pylist() == [None, "Snow"]


def test_null_in_freezing_rain_among_zeros_gives_null():
    out = gta.precip_type(flags([0.0], ZERO, [None], ZERO))
    assert types(out) == [None]


def test_flag_none_argument_treated_as_absent():
    # csnow is in the table but snow=None: it is never read, so rain alone gives 1
    out = gta.precip_type(flags([1], [1], [0], [0]), snow=None)
    assert types(out) == [1]


def test_flag_none_argument_with_freezing_rain_still_read():
    out = gta.precip_type(flags([1], [0], [1], [0]), snow=None, ice_pellets=None)
    assert types(out) == [3]


def test_missing_snow_variable_raises_naming_it():
    table = flags([1], [0], [0], [0])
    without = table.filter(pc.invert(pc.equal(table["shortName"], "csnow")))
    with pytest.raises(ValueError, match="csnow"):
        gta.precip_type(without)


# ---------------------------------------------------------------------------------------------------------------------
# 4. Code field


def test_code_nan_and_null_and_255_are_null():
    out = gta.precip_type(field("ptype", [float("nan"), None, 255, 1], pid=260015))
    assert types(out) == [None, None, None, 1]
    assert out["precip_type_name"].to_pylist() == [None, None, None, "Rain"]


def test_code_unknown_99_and_negative_keep_number_with_null_name():
    out = gta.precip_type(field("ptype", [99, -1], pid=260015))
    assert types(out) == [99, -1]
    assert out["precip_type_name"].to_pylist() == [None, None]


def test_code_fractional_rounding():
    # 4.9 rounds to 5 (the docstring says "the code rounded")
    out = gta.precip_type(field("ptype", [4.9, 0.2, 7.6], pid=260015))
    assert types(out) == [5, 0, 8]


def test_code_half_value_rounds_half_to_even():
    # documented: half to even
    assert types(gta.precip_type(field("ptype", [2.5, 3.5], pid=260015))) == [2, 4]


def test_code_and_flags_together_auto_raises_and_explicit_encodings_work():
    table = pa.concat_tables([field("ptype", [1]), flags([0], [1], [0], [0])])
    with pytest.raises(ValueError, match="both"):
        gta.precip_type(table, encoding="auto")
    assert types(gta.precip_type(table, encoding="code")) == [1]
    assert types(gta.precip_type(table, encoding="flags")) == [5]


def test_custom_code_name_used_and_default_ignored():
    table = pa.concat_tables([field("ptype_max3h", [8])])
    assert types(gta.precip_type(table, code="ptype_max3h")) == [8]
    with pytest.raises(ValueError, match="no 'crain'"):  # the default code name is not there: flags are looked for
        gta.precip_type(table)


def test_code_name_colliding_with_flag_raises():
    with pytest.raises(ValueError, match="different"):
        gta.precip_type(flags([1], [0], [0], [0]), code="crain")


# ---------------------------------------------------------------------------------------------------------------------
# 5. Pairing


def test_several_steps_and_members_in_one_table():
    parts = []
    for member, step, rain, snow in [(0, 3, 1, 0), (0, 6, 0, 1), (1, 3, 0, 1), (1, 6, 1, 0)]:
        parts.append(with_member(flags([rain], [snow], [0], [0], step=step, start=step - 3), member))
    out = gta.precip_type(pa.concat_tables(parts))
    got = sorted(zip(out["member"].to_pylist(), out["step"].to_pylist(), types(out)))
    assert got == [(0, 3, 1), (0, 6, 5), (1, 3, 5), (1, 6, 1)]


def test_several_members_without_member_column_is_ambiguous():
    table = pa.concat_tables([flags([1], [0], [0], [0]), flags([0], [1], [0], [0])])  # same step, no member
    with pytest.raises(ValueError, match="ambiguous"):
        gta.precip_type(table)


def test_flag_at_step_without_partners_raises():
    full = flags([1], [0], [0], [0], step=3)
    partial = field("crain", [1], step=6)  # step 6 has only crain
    with pytest.raises(ValueError, match="missing"):
        gta.precip_type(pa.concat_tables([full, partial]))


def test_flags_with_different_start_step_raise():
    good = flags([1], [0], [0], [0])
    shifted = pa.concat_tables([good.slice(0, 3), field("cicep", [0], start=1)])
    with pytest.raises(ValueError, match="startStep"):
        gta.precip_type(shifted)


def test_flags_with_different_row_counts_raise():
    good = flags([1, 0], [0, 1], [0, 0], [0, 0])
    short = pa.concat_tables([good.slice(0, 6), field("cicep", [0])])  # crain, csnow, cfrzr of 2 rows; cicep of 1
    with pytest.raises(ValueError, match="rows"):
        gta.precip_type(short)


def test_gefs_reader_and_table_paths_agree_apart_from_member():
    reader_out = gta.precip_type(gta.open(GEFS))
    table_out = gta.precip_type(gta.open(GEFS).to_table())
    assert table_out.equals(reader_out.drop_columns("member") if "member" in reader_out.column_names else reader_out)


def test_gefs_streamed_concatenated_equals_precip_type():
    streamed = pa.concat_tables(list(gta.precip_type_fields(gta.open(GEFS))))
    assert streamed.equals(gta.precip_type(gta.open(GEFS)))


# ---------------------------------------------------------------------------------------------------------------------
# 6. Snow depth


def test_water_units_m_versus_mm_is_1000x():
    values = [2.0]
    as_m = gta.snow_depth(field("asnow", values, pid=1), "asnow", water_units="m")["snow_depth"][0].as_py()
    as_mm = gta.snow_depth(field("asnow", values, pid=1), "asnow", water_units="mm")["snow_depth"][0].as_py()
    as_kg = gta.snow_depth(field("asnow", values, pid=1), "asnow", water_units="kg m**-2")["snow_depth"][0].as_py()
    assert as_m == pytest.approx(as_mm * 1000)
    assert as_mm == pytest.approx(as_kg)
    assert as_mm == pytest.approx(0.02)


def test_water_units_overrides_field_units():
    # pid 144 is metres, but water_units="kg m**-2" says the value is kg m**-2: 1 kg m**-2 is 1 mm, 0.01 m of snow
    out = gta.snow_depth(field("sf", [1.0], pid=144), water_units="kg m**-2")
    assert out["snow_depth"][0].as_py() == pytest.approx(0.01)


def test_unknown_parameter_id_without_water_units_raises():
    with pytest.raises(ValueError, match="water_units"):
        gta.snow_depth(field("sf", [1.0], pid=999))


def test_unknown_water_units_string_raises():
    with pytest.raises(ValueError, match="water_units"):
        gta.snow_depth(field("sf", [1.0], pid=144), water_units="inch")  # type: ignore[arg-type]


@pytest.mark.parametrize("bad", [0, -10, float("nan"), float("inf"), True, "10", "Temperature"])
def test_ratio_invalid_raises(bad):
    with pytest.raises(ValueError, match="ratio"):
        gta.snow_depth(field("sf", [1.0], pid=144), ratio=bad)  # type: ignore[arg-type]


def test_ratio_temperature_above_and_below_zero_degc_hand_computed():
    snow = field("sf", [0.001, 0.001], pid=144)
    temp = field("2t", [278.15, 268.15], start=3)  # +5 degC (capped to 0 degC), -5 degC
    out = gta.snow_depth(pa.concat_tables([snow, temp]), ratio="temperature")
    ratio_warm = 1000 / (67.92 + 51.25 * math.exp(0 / 2.59))  # capped at 0 degC
    ratio_cold = 1000 / (67.92 + 51.25 * math.exp(-5 / 2.59))
    assert out["snow_depth"].to_pylist() == pytest.approx([0.001 * ratio_warm, 0.001 * ratio_cold])
    assert out["snow_depth"][0].as_py() == pytest.approx(0.0084, abs=1e-4)


def test_null_temperature_gives_null_depth_and_null_snowfall_too():
    snow = field("sf", [0.001, None], pid=144)
    temp = field("2t", [None, 263.15], start=3)
    out = gta.snow_depth(pa.concat_tables([snow, temp]), ratio="temperature")
    assert out["snow_depth"].to_pylist() == [None, None]


def test_temperature_in_degc_matches_kelvin():
    snow = field("sf", [0.002], pid=144)
    k = gta.snow_depth(pa.concat_tables([snow, field("2t", [258.15], start=3)]), ratio="temperature")
    c = gta.snow_depth(
        pa.concat_tables([snow, field("2t", [-15.0], start=3)]), ratio="temperature", temperature_units="degC"
    )
    assert c["snow_depth"][0].as_py() == pytest.approx(k["snow_depth"][0].as_py())


def test_snowfall_with_temperature_only_at_other_step_raises():
    snow = field("sf", [0.001], pid=144, step=3)
    temp = field("2t", [263.15], step=6, start=3)
    with pytest.raises(ValueError, match="missing"):
        gta.snow_depth(pa.concat_tables([snow, temp]), ratio="temperature")


def test_snow_depth_from_table_fixed_ratio_nan_gives_null():
    # documented: null where an input is null or NaN (as precip_type)
    out = gta.snow_depth(field("sf", [float("nan")], pid=144))
    assert out["snow_depth"].to_pylist() == [None]


def test_negative_snowfall_passes_through():
    out = gta.snow_depth(field("sf", [-0.001], pid=144), ratio=10)
    assert out["snow_depth"][0].as_py() == pytest.approx(-0.01)


# ---------------------------------------------------------------------------------------------------------------------
# 7. snow_to_liquid_ratio


@pytest.mark.parametrize("celsius", [0.0, -5.0, -10.0, -30.0])
def test_ratio_formula_at_points(celsius):
    got = gta.snow_to_liquid_ratio([celsius + 273.15]).to_pylist()[0]
    want = 1000 / (67.92 + 51.25 * math.exp(min(celsius, 0.0) / 2.59))
    assert got == pytest.approx(want, rel=1e-9)


def test_ratio_known_values_at_points():
    got = gta.snow_to_liquid_ratio([273.15, 268.15, 263.15, 243.15]).to_pylist()
    assert got == pytest.approx([8.39, 13.27, 14.49, 14.72], abs=0.01)


def test_ratio_monotonic_as_temperature_falls():
    temps = [c + 273.15 for c in range(10, -41, -1)]  # 10 degC down to -40 degC
    got = gta.snow_to_liquid_ratio(temps).to_pylist()
    assert all(b >= a for a, b in zip(got, got[1:]))


def test_ratio_above_zero_capped_at_zero_value():
    got = gta.snow_to_liquid_ratio([273.15, 283.15, 300.0]).to_pylist()
    assert got[1] == got[0] and got[2] == got[0]


def test_ratio_nulls_stay_null():
    got = gta.snow_to_liquid_ratio([None, 263.15, None]).to_pylist()
    assert got[0] is None and got[2] is None and got[1] is not None


# ---------------------------------------------------------------------------------------------------------------------
# 8. Streaming


class FakeReader:
    """Just what precip_type_fields and snow_depth_fields use of a reader: map, _field_table, _selects_points."""

    def __init__(self, fields):
        self.fields = fields

    def map(self, fn, ordered=True, max_workers=None):
        for f in self.fields:
            yield fn(f)

    def _field_table(self, field, with_locations):
        return field.table

    def _selects_points(self):
        return False


def _fake_field(name, table, step, units=None):
    return SimpleNamespace(
        variable=name, member=0, level=0, level_type="surface", valid_time=T0, step=step, grid_id="g", units=units,
        table=table,
    )  # fmt: skip


def test_streamed_tables_before_error_stay_valid():
    complete = [
        _fake_field("crain", field("crain", [1.0, 0.0]), 3),
        _fake_field("csnow", field("csnow", [0.0, 1.0]), 3),
        _fake_field("cfrzr", field("cfrzr", [0.0, 0.0]), 3),
        _fake_field("cicep", field("cicep", [0.0, 0.0]), 3),
    ]
    lonely = [_fake_field("crain", field("crain", [1.0], step=6), 6)]  # no partners: raises at the end
    reader = FakeReader(complete + lonely)
    gen = gta.precip_type_fields(reader)
    first = next(gen)
    with pytest.raises(ValueError, match="without all their partners"):
        next(gen)
    assert first["precip_type"].to_pylist() == [1, 5]
    assert first["precip_type_name"].to_pylist() == ["Rain", "Snow"]


def test_streamed_snow_depth_before_error_stays_valid():
    good = [
        _fake_field("sf", field("sf", [0.001], pid=144), 3, units="m of water equivalent"),
        _fake_field("2t", field("2t", [263.15], start=3), 3, units="K"),
    ]
    lonely = [_fake_field("sf", field("sf", [0.001], pid=144, step=6), 6, units="m of water equivalent")]
    gen = gta.snow_depth_fields(FakeReader(good + lonely), ratio="temperature")
    first = next(gen)
    with pytest.raises(ValueError, match="without all their partners"):
        next(gen)
    assert first["snow_depth"][0].as_py() == pytest.approx(0.001 * gta.snow_to_liquid_ratio([263.15]).to_pylist()[0])
