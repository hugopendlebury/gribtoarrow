import datetime as dt
import math
import sys

import pyarrow as pa
import pytest

from gribtoarrow import timezones

LONDON = (51.5054, 0.0235)
NEW_YORK = (40.7128, -74.006)
SYDNEY = (-33.8688, 151.2093)
TOKYO = (35.6762, 139.6503)


def utc(*args: int) -> dt.datetime:
    return dt.datetime(*args, tzinfo=dt.timezone.utc)


def ts_array(
    values: list[dt.datetime | None], unit: str = "s", tz: str | None = None
) -> pa.Array:
    return pa.array(values, type=pa.timestamp(unit, tz=tz))


# ---- lookup ----------------------------------------------------------------


def test_lookup_known_cities() -> None:
    pytest.importorskip("tzfpy")
    lats = [LONDON[0], NEW_YORK[0], SYDNEY[0], TOKYO[0]]
    lons = [LONDON[1], NEW_YORK[1], SYDNEY[1], TOKYO[1]]
    out = timezones.lookup(lats, lons)
    assert out.type == pa.string()
    assert out.to_pylist() == [
        "Europe/London",
        "America/New_York",
        "Australia/Sydney",
        "Asia/Tokyo",
    ]


def test_lookup_nulls_and_nan_and_out_of_range() -> None:
    pytest.importorskip("tzfpy")
    lats = [LONDON[0], None, math.nan, 95.0, 0.0, 10.0]
    lons = [LONDON[1], 0.0, 0.0, 0.0, 200.0, math.nan]
    assert timezones.lookup(lats, lons).to_pylist() == [
        "Europe/London",
        None,
        None,
        None,
        None,
        None,
    ]


def test_lookup_accepts_pyarrow_arrays_and_numpy_like_input() -> None:
    pytest.importorskip("tzfpy")
    lats = pa.array([LONDON[0], NEW_YORK[0]], pa.float32())
    lons = pa.array([LONDON[1], NEW_YORK[1]], pa.float64())
    assert timezones.lookup(lats, lons).to_pylist() == [
        "Europe/London",
        "America/New_York",
    ]
    assert timezones.lookup(pa.chunked_array([lats]), lons).to_pylist() == [
        "Europe/London",
        "America/New_York",
    ]


def test_lookup_repeated_points() -> None:
    pytest.importorskip("tzfpy")
    lats = [LONDON[0], NEW_YORK[0], LONDON[0], LONDON[0], NEW_YORK[0]]
    lons = [LONDON[1], NEW_YORK[1], LONDON[1], LONDON[1], NEW_YORK[1]]
    assert timezones.lookup(lats, lons).to_pylist() == [
        "Europe/London",
        "America/New_York",
        "Europe/London",
        "Europe/London",
        "America/New_York",
    ]


def test_lookup_ocean_returns_etc_gmt() -> None:
    pytest.importorskip("tzfpy")
    # mid South Pacific, far from any land: tzfpy answers with an Etc/GMT zone
    out = timezones.lookup([-50.0], [-120.0]).to_pylist()
    assert out[0] is not None and out[0].startswith("Etc/GMT")


def test_lookup_length_mismatch_raises() -> None:
    pytest.importorskip("tzfpy")
    with pytest.raises(ValueError):
        timezones.lookup([1.0, 2.0], [1.0])


def test_lookup_without_tzfpy_raises_clear_import_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # a None entry in sys.modules makes `import tzfpy` raise ImportError
    monkeypatch.setitem(sys.modules, "tzfpy", None)
    with pytest.raises(ImportError) as info:
        timezones.lookup([51.5], [0.0])
    assert str(info.value) == (
        'gribtoarrow.timezones.lookup needs the optional dependency tzfpy: pip install "gribtoarrow[timezones]"'
    )


# ---- to_local --------------------------------------------------------------


def test_to_local_london_winter_and_summer() -> None:
    ts = ts_array([utc(2024, 1, 15, 9), utc(2024, 7, 15, 9)])
    out = timezones.to_local(ts, "Europe/London")
    assert out.type == pa.timestamp("s")
    assert out.to_pylist() == [
        dt.datetime(2024, 1, 15, 9),
        dt.datetime(2024, 7, 15, 10),
    ]


def test_to_local_new_york_evening() -> None:
    ts = ts_array([utc(2024, 1, 24, 3)])
    assert timezones.to_local(ts, "America/New_York").to_pylist() == [
        dt.datetime(2024, 1, 23, 22)
    ]


def test_to_local_london_dst_transitions() -> None:
    # spring forward 2024-03-31 01:00 UTC: 00:59 GMT -> 02:00 BST
    spring = ts_array(
        [utc(2024, 3, 31, 0, 59), utc(2024, 3, 31, 1, 0), utc(2024, 3, 31, 1, 59)]
    )
    assert timezones.to_local(spring, "Europe/London").to_pylist() == [
        dt.datetime(2024, 3, 31, 0, 59),
        dt.datetime(2024, 3, 31, 2, 0),
        dt.datetime(2024, 3, 31, 2, 59),
    ]
    # fall back 2024-10-27 01:00 UTC: 01:59 BST -> 01:00 GMT (ambiguous wall time, but UTC->local is unique)
    fall = ts_array(
        [utc(2024, 10, 27, 0, 59), utc(2024, 10, 27, 1, 0), utc(2024, 10, 27, 1, 30)]
    )
    assert timezones.to_local(fall, "Europe/London").to_pylist() == [
        dt.datetime(2024, 10, 27, 1, 59),
        dt.datetime(2024, 10, 27, 1, 0),
        dt.datetime(2024, 10, 27, 1, 30),
    ]


def test_to_local_new_york_dst_transitions() -> None:
    # spring forward 2024-03-10 07:00 UTC: 02:00 EST -> 03:00 EDT
    spring = ts_array([utc(2024, 3, 10, 6, 59), utc(2024, 3, 10, 7, 0)])
    assert timezones.to_local(spring, "America/New_York").to_pylist() == [
        dt.datetime(2024, 3, 10, 1, 59),
        dt.datetime(2024, 3, 10, 3, 0),
    ]
    # fall back 2024-11-03 06:00 UTC: 02:00 EDT -> 01:00 EST
    fall = ts_array([utc(2024, 11, 3, 5, 59), utc(2024, 11, 3, 6, 0)])
    assert timezones.to_local(fall, "America/New_York").to_pylist() == [
        dt.datetime(2024, 11, 3, 1, 59),
        dt.datetime(2024, 11, 3, 1, 0),
    ]


def test_to_local_mixed_timezones_with_nulls() -> None:
    ts = ts_array(
        [
            utc(2024, 7, 1, 12),
            utc(2024, 7, 1, 12),
            None,
            utc(2024, 7, 1, 12),
            utc(2024, 7, 1, 12),
        ]
    )
    tz = pa.array(
        ["Europe/London", "Australia/Sydney", "America/New_York", None, "Europe/London"]
    )
    assert timezones.to_local(ts, tz).to_pylist() == [
        dt.datetime(2024, 7, 1, 13),
        dt.datetime(2024, 7, 1, 22),
        None,
        None,
        dt.datetime(2024, 7, 1, 13),
    ]


def test_to_local_tz_list_and_length_mismatch() -> None:
    ts = ts_array([utc(2024, 7, 1, 12), utc(2024, 7, 1, 12)])
    assert timezones.to_local(ts, ["Asia/Tokyo", "Asia/Tokyo"]).to_pylist() == [
        dt.datetime(2024, 7, 1, 21),
        dt.datetime(2024, 7, 1, 21),
    ]
    with pytest.raises(ValueError):
        timezones.to_local(ts, ["Asia/Tokyo"])


def test_to_local_empty_input() -> None:
    ts = ts_array([])
    assert timezones.to_local(ts, "Europe/London").to_pylist() == []
    assert timezones.to_local(ts, pa.array([], pa.string())).to_pylist() == []


@pytest.mark.parametrize("unit", ["s", "ms", "us", "ns"])
def test_to_local_preserves_unit(unit: str) -> None:
    ts = ts_array([utc(2024, 7, 1, 12)], unit=unit)
    out = timezones.to_local(ts, "Europe/London")
    assert out.type == pa.timestamp(unit)
    assert out.to_pylist() == [dt.datetime(2024, 7, 1, 13)]


def test_to_local_tz_aware_input_is_converted_from_instant() -> None:
    ts = ts_array([utc(2024, 7, 1, 12)], tz="America/New_York")
    out = timezones.to_local(ts, "Asia/Tokyo")
    assert out.type == pa.timestamp("s")
    assert out.to_pylist() == [dt.datetime(2024, 7, 1, 21)]


def test_to_local_rejects_non_timestamp() -> None:
    with pytest.raises(TypeError):
        timezones.to_local(pa.array([1, 2]), "Europe/London")


def test_to_local_with_lookup_result() -> None:
    pytest.importorskip("tzfpy")
    names = timezones.lookup([LONDON[0], NEW_YORK[0]], [LONDON[1], NEW_YORK[1]])
    ts = ts_array([utc(2024, 1, 24, 3), utc(2024, 1, 24, 3)])
    assert timezones.to_local(ts, names).to_pylist() == [
        dt.datetime(2024, 1, 24, 3),
        dt.datetime(2024, 1, 23, 22),
    ]


# ---- polars round trip ------------------------------------------------------


def test_polars_round_trip() -> None:
    pl = pytest.importorskip("polars")
    pytest.importorskip("tzfpy")
    names = timezones.lookup([LONDON[0], NEW_YORK[0]], [LONDON[1], NEW_YORK[1]])
    ts = ts_array([utc(2024, 1, 24, 3), utc(2024, 7, 1, 12)], unit="ms")
    local = timezones.to_local(ts, names)
    df = pl.DataFrame(
        {
            "timezone": pl.from_arrow(names),
            "local_datetime": pl.from_arrow(local),
        }
    )
    assert df["timezone"].to_list() == ["Europe/London", "America/New_York"]
    assert df["local_datetime"].dtype == pl.Datetime("ms")
    assert df["local_datetime"].to_list() == [
        dt.datetime(2024, 1, 24, 3),
        dt.datetime(2024, 7, 1, 8),
    ]


def test_bundled_tzdata_version_is_an_iana_release():
    import re

    assert re.fullmatch(r"\d{4}[a-z]", timezones.bundled_tzdata_version())
