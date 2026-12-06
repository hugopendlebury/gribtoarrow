"""Regression tests: missingValue without a bitmap, tryGetKey types and 0..360 location longitudes."""
import polars as pl
import pytest

from gribtoarrow import GribReader


def _table(points, names=None):
    return pl.DataFrame({"name": names or [str(i) for i in range(len(points))],
                         "lat": [p[0] for p in points], "lon": [p[1] for p in points]}).to_arrow()


def test_value_equal_to_missing_value_is_kept_without_a_bitmap(resource):
    # no_bitmap_missing_value.grib2: a simple packed lambert message (bitmapPresent = 0, missingValue = 9999) whose
    # value at index i is i, except 9999.0 at the indexes 0, 1, 1234 and 2999 (made with eccodes-python from
    # lambert_small.grib2)
    path = str(resource / "no_bitmap_missing_value.grib2")
    message = next(iter(GribReader(path)))
    assert message.getNumericParameterOrDefault("bitmapPresent") == 0
    grid = pl.from_arrow(message.getData())
    assert grid["Values"].to_list().count(9999.0) == 4
    indexes = [0, 1, 1234, 2999, 5, 2000]
    points = [(grid["Latitudes"][i], grid["Longitudes"][i]) for i in indexes]
    reader = GribReader(path).withLocations(_table(points))
    df = pl.from_arrow(next(iter(reader)).getDataWithLocations()).sort("surrogate_key")
    assert df["value"].null_count() == 0
    assert df["value"].to_list() == [9999.0, 9999.0, 9999.0, 9999.0, 5.0, 2000.0]


def test_bitmap_messages_still_give_nulls(resource):
    points = [(lat, lon) for lat in range(-60, 61, 5) for lon in range(-170, 171, 10)]
    nulls = 0
    for message in GribReader(str(resource / "missing_values.grib")).withLocations(_table(points)):
        assert message.getNumericParameterOrDefault("bitmapPresent") == 1
        nulls += pl.from_arrow(message.getDataWithLocations())["value"].null_count()
    assert nulls > 0


def test_try_get_key_types(resource):
    message = next(iter(GribReader(str(resource / "multi_version_multi_grids.grib"))))
    assert message.tryGetKey("typeOfLevel") == "surface"
    level = message.tryGetKey("level")  # 0 on a surface message
    assert level == 0 and isinstance(level, int)
    assert isinstance(message.tryGetKey("shortName"), str)
    assert isinstance(message.tryGetKey("editionNumber"), int)
    assert isinstance(message.tryGetKey("latitudeOfFirstGridPointInDegrees"), float)
    assert message.tryGetKey("noSuchKeyAnywhere") is None


def test_longitudes_0_to_360_match_negative_longitudes_on_a_regional_grid(resource):
    path = str(resource / "multi_version_multi_grids.grib")
    houston = 29.76
    places = [(houston, -95.34), (houston, 264.66)]
    reader = GribReader(path).withLocations(_table(places, ["west", "east"]))
    seen = 0
    for message in reader:
        df = pl.from_arrow(message.getDataWithLocations()).sort("name")
        if df.height == 0:
            continue  # a grid which doesn't cover Houston
        seen += 1
        assert df["name"].to_list() == ["east", "west"]
        east, west = df.row(0, named=True), df.row(1, named=True)
        # the passthrough column keeps the lon the caller gave
        assert (east["lon"], west["lon"]) == (264.66, -95.34)
        for key in ("nearestlatitude", "nearestlongitude", "value", "distance"):
            assert east[key] == west[key]
    assert seen > 0
