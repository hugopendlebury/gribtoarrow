"""Ensemble statistics against the same computed by polars from the table of all the members."""

import math
import struct
from pathlib import Path

import polars as pl
import pyarrow as pa
import pytest

import gribtoarrow as gta
from gribtoarrow import GribReader, _core

HERE = Path(__file__).parent
GEFS = HERE / "gep01.t00z.pgrb2a.0p50.f003"
STATISTICS = ["mean", "std", "min", "max", "median", "p90", "p2.5"]
LOCATIONS = pa.table({"lat": [59.9, 58.2, -33.9], "lon": [10.7, 8.0, 151.2], "name": ["a", "b", "c"]})
REGION = {"type": "Polygon", "coordinates": [[[4, 58], [12, 58], [12, 62], [4, 62], [4, 58]]]}


def message(variable, **selection):
    """The bytes of a message of the GEFS file."""
    field = next(iter(GribReader(GEFS).where(variable=variable, **selection)))
    start = int(field.try_get_key("offset"))
    return GEFS.read_bytes()[start : start + int(field.try_get_key("totalLength"))]


def as_member(data, member, shift):
    """A GRIB2 message as another member, whose values are higher by ``shift``."""
    data, position = bytearray(data), 16
    while data[position : position + 4] != b"7777":
        length, section = struct.unpack_from(">IB", data, position)
        if section == 4:
            assert struct.unpack_from(">H", data, position + 7)[0] in (1, 11)
            data[position + 35] = member
        if section == 5:  # value = (reference + packed * 2^E) / 10^D
            (reference,) = struct.unpack_from(">f", data, position + 11)
            (decimal,) = struct.unpack_from(">H", data, position + 17)
            decimal = -(decimal & 0x7FFF) if decimal & 0x8000 else decimal
            struct.pack_into(">f", data, position + 11, reference + shift * 10**decimal)
        position += length
    return bytes(data)


SHIFTS = {0: 0.0, 1: 2.5, 2: -4.0, 3: 1.0, 4: 7.25}


@pytest.fixture(scope="module")
def files(tmp_path_factory):
    """A file for each member, with two variables."""
    folder = tmp_path_factory.mktemp("gefs")
    t2m, gh = message("2t"), message("gh", level=500)
    for member, shift in SHIFTS.items():
        (folder / f"gep{member:02}.grib2").write_bytes(as_member(t2m, member, shift) + as_member(gh, member, shift * 3))
    return folder


def expected(table, above=(), below=(), ddof=0):
    """By polars, from the values of all the members."""
    frame = pl.from_arrow(table)
    if "Latitudes" in frame.columns:
        frame = frame.drop("forecast_date")  # of identity_columns
    points = [c for c in frame.columns if c not in ("message_id", "modelNo", "Values", "value")]
    x = pl.col("Values" if "Values" in frame.columns else "value")
    return frame.group_by(points, maintain_order=True).agg(
        x.mean().alias("mean"), x.std(ddof=ddof).alias("std"), x.min().alias("min"), x.max().alias("max"),
        x.median().alias("median"), x.quantile(0.9, "linear").alias("p90"), x.quantile(0.025, "linear").alias("p2.5"),
        *((x > t).mean().alias(f"prob_above_{t}") for t in above),
        *((x < t).mean().alias(f"prob_below_{t}") for t in below),
        x.count().cast(pl.Int64).alias("members"),
    )  # fmt: skip


def check(got, wanted):
    from polars.testing import assert_frame_equal

    got = pl.from_arrow(got)
    assert set(got.columns) == set(wanted.columns)
    keys = [c for c in got.columns if c not in (*STATISTICS, "members") and not c.startswith("prob_")]
    plain = lambda f: f.select(got.columns).with_columns(pl.col(pl.Categorical).cast(pl.String)).sort(keys)  # noqa: E731
    assert_frame_equal(plain(got), plain(wanted), rel_tol=1e-9, abs_tol=1e-6)


CONFIGURATIONS = {
    "grid": lambda r: r,
    "locations": lambda r: r.with_locations(LOCATIONS),
    "shapes": lambda r: r.with_shapes(REGION),
}


@pytest.mark.parametrize("configuration", CONFIGURATIONS)
def test_against_polars(files, configuration):
    configure = CONFIGURATIONS[configuration]
    reader = configure(gta.open(str(files / "gep*")))
    table = configure(gta.open(str(files / "gep*"))).to_table(identity_columns=True)
    got = gta.ensemble_statistics(reader, statistics=STATISTICS, above=[280.5, 5500], below=270)
    check(got, expected(table, above=[280.5, 5500], below=[270]))
    assert set(got["members"].to_pylist()) == {5}
    assert 0 < pl.from_arrow(got)["std"].max() < 15
    check(gta.ensemble_statistics(table, statistics=STATISTICS, above=[280.5, 5500], below=270), pl.from_arrow(got))


def test_known_numbers(files):
    got = gta.ensemble_statistics(gta.open(str(files / "gep*")).with_locations(LOCATIONS), "2t", statistics=STATISTICS)
    control = GribReader(files / "gep00.grib2").where(variable="2t").with_locations(LOCATIONS).to_table()
    for row, value in zip(got.to_pylist(), control["value"].to_pylist()):
        assert row["mean"] - value == pytest.approx(1.35, abs=1e-3)
        assert row["min"] - value == pytest.approx(-4, abs=1e-3)
        assert row["max"] - value == pytest.approx(7.25, abs=1e-3)
        assert row["median"] - value == pytest.approx(1, abs=1e-3)
        assert row["std"] == pytest.approx(math.sqrt(sum((s - 1.35) ** 2 for s in SHIFTS.values()) / 5), abs=1e-3)
    assert got["name"].to_pylist() == ["a", "b", "c"]
    assert got.column_names[-8:] == [*STATISTICS, "members"]


def test_streamed(files):
    tables = list(gta.ensemble_statistics_fields(str(files / "gep*"), max_workers=4))
    assert [set(t["shortName"].to_pylist()) for t in tables] == [{"2t"}, {"gh"}]
    assert pa.concat_tables(tables).equals(gta.ensemble_statistics(str(files / "gep*"), max_workers=1))
    # the same whatever the order of the messages in the files
    joined = b"".join(p.read_bytes() for p in sorted(files.iterdir()))
    assert gta.ensemble_statistics(joined).equals(pa.concat_tables(tables))


def test_selection_of_members(files):
    reader = gta.open(str(files / "gep*")).with_locations(LOCATIONS).where(member=range(1, 5))
    got = gta.ensemble_statistics(reader, "2t", ddof=1)
    assert set(got["members"].to_pylist()) == {4}
    table = gta.open(str(files / "gep*")).where(member=[1, 2, 3, 4], variable="2t").with_locations(LOCATIONS).to_table()
    wanted = expected(table, ddof=1).drop("median", "p90", "p2.5")
    check(got, wanted)


def test_parquet(files, tmp_path):
    reader = gta.open(str(files / "gep*")).with_locations(LOCATIONS)
    reader.to_parquet(tmp_path / "out")
    check(gta.ensemble_statistics(tmp_path / "out", statistics=STATISTICS), pl.from_arrow(gta.ensemble_statistics(reader, statistics=STATISTICS)))


def test_names_and_conversions(files):
    reader = gta.open(str(files / "gep*")).with_locations(LOCATIONS).where(variable="2t")
    got = gta.ensemble_statistics(reader, names="v1")
    assert {"latitude", "longitude", "mean"} <= set(got.column_names)
    none = pa.array([None], pa.float64())
    celsius = pa.table({"parameterId": [167], "addition_value": none, "subtraction_value": [273.15],
                        "multiplication_value": none, "division_value": none, "ceiling_value": none})  # fmt: skip
    kelvin = got["mean"].to_pylist()
    got = gta.ensemble_statistics(gta.open(str(files / "gep*")).with_locations(LOCATIONS).with_conversions(celsius), "2t")
    assert got["mean"].to_pylist() == pytest.approx([k - 273.15 for k in kelvin])


def test_tables_of_points(files):
    table = gta.open(str(files / "gep*")).with_locations(LOCATIONS).to_table()
    wanted = pl.from_arrow(gta.ensemble_statistics(table, "2t"))
    # a table for each member, whose message_id start at 0 in each, and rows by location
    parts = [GribReader(p).with_locations(LOCATIONS).to_table() for p in sorted(files.iterdir())]
    check(gta.ensemble_statistics(pa.concat_tables(parts), "2t"), wanted)
    check(gta.ensemble_statistics(pl.from_arrow(table).sort("name", maintain_order=True), "2t"), wanted)
    moved = LOCATIONS.set_column(0, "lat", pa.array([50.0, 58.2, -33.9]))
    parts[0] = GribReader(files / "gep00.grib2").with_locations(moved).to_table()
    with pytest.raises(ValueError, match="not on the same points"):
        gta.ensemble_statistics(pa.concat_tables(parts), "2t")
    with pytest.raises(ValueError, match="modelNo"):
        gta.ensemble_statistics(table.drop_columns("modelNo"))


def test_fields_without_a_member_are_left_out(files):
    got = gta.ensemble_statistics([files / "gep00.grib2", files / "gep01.grib2", HERE / "lambert_small.grib2"])
    assert set(got["members"].to_pylist()) == {2}
    with pytest.raises(ValueError, match="no field of 'refc' of an ensemble member"):
        gta.ensemble_statistics(HERE / "lambert_small.grib2", "refc")


def test_derived_fields_of_members(tmp_path):
    """De-accumulated for each member first."""
    tp = message("tp")
    for member in range(3):
        (tmp_path / f"m{member}").write_bytes(as_member(tp, member, member))
    reader = gta.open(str(tmp_path / "m*")).with_derived(gta.deaccumulated("tp", interval=3), original="drop")
    rows = reader.with_locations(LOCATIONS).to_table()
    got = gta.ensemble_statistics(reader, statistics="max", above=1.5)
    wanted = pl.from_arrow(rows).group_by("name", maintain_order=True).agg(
        pl.col("value").max().alias("max"), (pl.col("value") > 1.5).mean().alias("p"), pl.len().alias("members")
    )
    assert got["max"].to_pylist() == wanted["max"].to_list() and len(wanted) == 3
    assert got["prob_above_1.5"].to_pylist() == pytest.approx(wanted["p"].to_list())
    assert got["members"].to_pylist() == wanted["members"].to_list() == [3, 3, 3]
    assert "derived" not in got.column_names


def test_errors(files):
    path = files / "gep00.grib2"
    with pytest.raises(ValueError, match="member 0 has several fields of '2t'"):
        gta.ensemble_statistics([path, path])
    for arguments, expected_error in (
        ({"statistics": "average"}, "unknown statistic"),
        ({"statistics": "p101"}, "unknown statistic"),
        ({"statistics": ()}, "no statistics"),
        ({"statistics": ["p90", "p90"]}, "twice"),
        ({"above": float("nan")}, "finite"),
        ({"ddof": -1}, "ddof"),
    ):
        with pytest.raises(ValueError, match=expected_error):
            gta.ensemble_statistics_fields(path, **arguments)  # raises at once, not at the first table
    named = LOCATIONS.append_column("mean", pa.array([1, 2, 3]))
    with pytest.raises(ValueError, match="rename"):
        gta.ensemble_statistics(GribReader(path).with_locations(named))
    with pytest.raises(ValueError, match="identity_columns"):
        gta.ensemble_statistics(GribReader(path).to_table().replace_schema_metadata(None))


def test_missing_values():
    accumulator = _core.EnsembleAccumulator(3, [1.0], [], True)
    for values in ([1.0, None, None], [3.0, 5.0, None], [8.0, float("nan"), None]):
        accumulator.add(pa.array(values, pa.float64()))
    table = pa.table(accumulator.result([50.0, 100.0], 1)).to_pydict()
    assert table["count"] == [3, 1, 0]
    assert table["mean"] == [4.0, 5.0, None]
    assert table["std"] == [pytest.approx(math.sqrt(13)), None, None]
    assert table["above0"] == [pytest.approx(2 / 3), 1.0, None]
    assert table["percentile0"] == [3.0, 5.0, None] and table["percentile1"] == [8.0, 5.0, None]
    with pytest.raises(ValueError, match="points"):
        accumulator.add(pa.array([1.0]))
