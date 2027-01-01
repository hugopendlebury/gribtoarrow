"""The format-independent helpers of ``gribtoarrow._located``: the option validation and defaults, the column layout of
a location result (also the empty one) and the ``local_time`` columns, checked directly rather than through a reader."""

import datetime

import pyarrow as pa
import pytest

from gribtoarrow import _located

# ---- location_options ---------------------------------------------------------------------------------------------


def test_defaults_are_the_nearest_grid_point():
    options = _located.location_options("cell", None, 1, None)
    assert options == _located.LocationOptions(valid=False, max_distance=None, neighbours=1, idw=False)
    assert options.is_default
    assert not options.rank


def test_nearest_valid_without_max_distance_uses_the_default_distance():
    options = _located.location_options("valid", None, 1, None)
    assert options.valid
    assert options.max_distance == _located.DEFAULT_VALID_DISTANCE_KM == 75.0
    assert not options.is_default


def test_max_distance_is_a_float_in_km():
    assert _located.location_options("cell", 10, 1, None).max_distance == 10.0
    assert isinstance(_located.location_options("cell", 10, 1, None).max_distance, float)
    assert _located.location_options("valid", 12.5, 1, None).max_distance == 12.5


def test_rank_is_only_for_several_neighbours_not_interpolated():
    assert _located.location_options("cell", None, 3, None).rank
    assert not _located.location_options("cell", None, 3, "idw").rank
    assert _located.location_options("cell", None, 3, "idw").idw


def test_bilinear_has_one_row_and_no_distance_limit():
    for nearest in ("cell", "valid"):
        for neighbours in (1, 4):
            options = _located.location_options(nearest, None, neighbours, "bilinear")
            assert options.bilinear and not (options.idw or options.rank or options.is_default)
            assert options.max_distance is None and options.valid == (nearest == "valid")


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (("bad", None, 1, None), "nearest must be 'cell' or 'valid', got 'bad'"),
        (("cell", None, 1, "linear"), "interpolate must be None, 'idw' or 'bilinear', got 'linear'"),
        (("cell", None, 0, None), "neighbours must be a positive integer, got 0"),
        (("cell", None, True, None), "neighbours must be a positive integer, got True"),
        (("cell", None, "4", None), "neighbours must be a positive integer, got '4'"),
        (("cell", None, 1, "idw"), "interpolate='idw' needs neighbours >= 2"),
        (("cell", None, 3, "bilinear"), "interpolate='bilinear' uses the 4 corners of the grid cell: leave out neighbours (got 3)"),
        (("cell", 5, 1, "bilinear"), "interpolate='bilinear' uses the corners of the grid cell: max_distance does not apply"),
        (("cell", -1.0, 1, None), "max_distance must be a positive number of km, got -1.0"),
        (("cell", 0, 1, None), "max_distance must be a positive number of km, got 0"),
        (("cell", True, 1, None), "max_distance must be a positive number of km, got True"),
        (("cell", "far", 1, None), "max_distance must be a positive number of km, got 'far'"),
    ],
)
def test_invalid_options_raise_value_error(args, message):
    with pytest.raises(ValueError) as info:
        _located.location_options(*args)
    assert str(info.value) == message


# ---- located_columns ----------------------------------------------------------------------------------------------

HEAD = (1234, 7, datetime.datetime(2024, 1, 1, 6), datetime.datetime(2024, 1, 1, 9))


def test_located_columns_order_and_types():
    passthrough = pa.table({"name": ["a", "b"], "surrogate_key": pa.array([1, 2], pa.uint32())})
    tail = [("distance", pa.array([0.5, 1.5])), ("value", pa.array([280.0, None]))]
    table = _located.located_columns(passthrough, 2, HEAD, tail)
    assert table.column_names == ["name", "surrogate_key", "parameterId", "modelNo", "forecast_date", "datetime", "distance", "value"]
    assert table.schema.types == [
        pa.string(),
        pa.uint32(),
        pa.int32(),
        pa.uint8(),
        pa.timestamp("us"),
        pa.timestamp("us"),
        pa.float64(),
        pa.float64(),
    ]
    assert table["parameterId"].to_pylist() == [1234, 1234]
    assert table["modelNo"].to_pylist() == [7, 7]
    assert table["datetime"].to_pylist() == [HEAD[3], HEAD[3]]
    assert table["value"].to_pylist() == [280.0, None]


def test_located_columns_empty_keeps_names_and_types():
    passthrough = pa.table({"name": pa.array([], pa.string())})
    tail = [("latitude", pa.array([], pa.float64())), ("rank", pa.array([], _located.RANK_TYPE))]
    table = _located.located_columns(passthrough, 0, HEAD, tail)
    assert table.num_rows == 0
    assert table.column_names == ["name", "parameterId", "modelNo", "forecast_date", "datetime", "latitude", "rank"]
    assert table.schema.types[-1] == pa.int32()
    assert table.schema.field("datetime").type == pa.timestamp("us")


def test_repeat_string_is_dictionary_encoded():
    column = _located.repeat_string("sst", 3)
    assert isinstance(column.type, pa.DictionaryType)
    assert column.to_pylist() == ["sst"] * 3


# ---- local time ---------------------------------------------------------------------------------------------------


def _timed_table():
    return pa.table(
        {
            "surrogate_key": pa.array([1, 2], pa.uint32()),
            "datetime": pa.array(
                [datetime.datetime(2024, 1, 1, 12), datetime.datetime(2024, 1, 1, 12)], pa.timestamp("us")
            ),
            "value": [1.0, 2.0],
        }
    )


def test_with_local_time_none_returns_the_table_unchanged():
    table = _timed_table()
    assert _located.with_local_time(table, None) is table


def test_with_local_time_appends_zone_and_local_datetime():
    pytest.importorskip("tzfpy")
    keys = pa.array([1, 2], pa.uint32())
    names = pa.array(["Europe/London", "Asia/Tokyo"], pa.string())
    table = _located.with_local_time(_timed_table(), (keys, names))
    assert table.column_names == ["surrogate_key", "datetime", "value", "timezone", "local_datetime"]
    assert table["timezone"].to_pylist() == ["Europe/London", "Asia/Tokyo"]
    assert table["local_datetime"].to_pylist() == [
        datetime.datetime(2024, 1, 1, 12),
        datetime.datetime(2024, 1, 1, 21),
    ]


def test_location_zones_rejects_an_existing_zone_column():
    table = _timed_table().append_column("timezone", pa.array(["x", "y"]))
    with pytest.raises(ValueError, match="local_time=True adds the column 'timezone'"):
        _located.location_zones(table.append_column("lat", pa.array([50.0, 51.0])).append_column("lon", pa.array([0.0, 1.0])))
