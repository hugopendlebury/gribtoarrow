"""``GribReader.with_shapes`` (docs/plans/shapes.md S4): the rows selected on real grids (regular, lambert, reduced),
the schema, ``if_empty``, ``cells=``, the mutual exclusion with ``with_locations``, ``to_table`` / ``to_parquet`` and
the once per grid cache. The membership is checked against ``shapes._reference_contains`` (pure Python, slow) on small
grids, and against the C++ kernels on the 0.5 degree global grid.
"""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from gribtoarrow import GribReader, shapes
from gribtoarrow.shapes import _reference_contains

TESTS = Path(__file__).resolve().parent
NORWAY = TESTS / "norway.grb"
LAMBERT = TESTS / "lambert_small.grib2"
OTHER = TESTS / "other_grids_small.grib2"
GLOBAL = TESTS / "gep01.t00z.pgrb2a.0p50.f003"

NO_BOTH = "with_shapes and with_locations can not be used together on one reader: use one reader for each"


def box(lon0, lat0, lon1, lat1):
    return {
        "type": "Polygon",
        "coordinates": [[[lon0, lat0], [lon1, lat0], [lon1, lat1], [lon0, lat1], [lon0, lat0]]],
    }


# two overlapping boxes, a box with a hole, a multipolygon and a tiny one inside no cell centre
NORWAY_SHAPES = {
    "a": box(7.2, 58.0, 8.4, 58.5),
    "b": box(8.0, 58.2, 9.0, 58.7),
    "hole": {
        "type": "Polygon",
        "coordinates": [
            [[7.0, 58.0], [9.4, 58.0], [9.4, 58.8], [7.0, 58.8], [7.0, 58.0]],
            [[7.5, 58.2], [9.0, 58.2], [9.0, 58.6], [7.5, 58.6], [7.5, 58.2]],
        ],
    },
    "multi": {
        "type": "MultiPolygon",
        "coordinates": [box(7.0, 57.9, 7.3, 58.1)["coordinates"], box(9.1, 58.6, 9.4, 58.8)["coordinates"]],
    },
    "tiny": box(7.711, 58.311, 7.712, 58.312),
}


def first(path):
    reader = GribReader(path)
    return reader, next(iter(reader))


def grid_of(message):
    data = message.get_data()
    return data["Latitudes"].to_pylist(), data["Longitudes"].to_pylist(), data["Values"].to_pylist()


def members(table):
    return list(zip(table["shape_id"].to_pylist(), table["latitude"].to_pylist(), table["longitude"].to_pylist()))


def reference(shape_set, lats, lons):
    ref = _reference_contains(shape_set, lats, lons)
    return [(s, lats[i], lons[i]) for s, i in zip(ref["shape_id"].to_pylist(), ref["point_index"].to_pylist())]


# ---- schema --------------------------------------------------------------------------------------------------------


def test_schema_of_get_data_in_shapes():
    reader = GribReader(NORWAY).with_shapes(NORWAY_SHAPES, if_empty="skip")
    table = next(iter(reader)).get_data_in_shapes()
    assert table.schema.names == [
        "shape_id",
        "shape",
        "parameterId",
        "modelNo",
        "forecast_date",
        "datetime",
        "latitude",
        "longitude",
        "value",
    ]
    assert [str(f.type) for f in table.schema] == [
        "uint32",
        "dictionary<values=string, indices=int32, ordered=0>",
        "int32",
        "uint8",
        "timestamp[us]",
        "timestamp[us]",
        "double",
        "double",
        "double",
    ]
    assert set(table["shape"].to_pylist()) == {"a", "b", "hole", "multi"}


def test_properties_and_fraction_column_position():
    geojson = {
        "type": "FeatureCollection",
        "features": [
            {"type": "Feature", "properties": {"name": "A", "n": 1}, "geometry": box(7.2, 58.0, 8.4, 58.5)},
            {"type": "Feature", "properties": {"name": "B", "n": 2}, "geometry": box(8.0, 58.2, 9.0, 58.7)},
        ],
    }
    reader = GribReader(NORWAY).with_shapes(geojson, label="name", properties=True, cells="fraction")
    table = next(iter(reader)).get_data_in_shapes()
    assert table.schema.names[:5] == ["shape_id", "shape", "fraction", "name", "n"]
    assert table.schema.field("fraction").type == pa.float32()
    assert set(table["shape"].to_pylist()) == {"A", "B"}
    assert all(0 < f <= 1 for f in table["fraction"].to_pylist())
    assert table["name"].to_pylist() == table["shape"].to_pylist()


def test_to_table_prepends_the_identity_columns():
    reader = GribReader(NORWAY).with_shapes(NORWAY_SHAPES["a"])
    table = reader.to_table(max_workers=2)
    assert table.schema.names[:6] == ["message_id", "shortName", "step", "startStep", "level", "typeOfLevel"]
    assert "shape_id" in table.schema.names and "latitude" in table.schema.names
    assert "Latitudes" not in table.schema.names
    assert table.num_rows > 0


# ---- membership ----------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("path", [NORWAY, LAMBERT])
def test_members_equal_the_reference_and_values_equal_get_data(path):
    reader, message = first(path)
    lats, lons, values = grid_of(message)
    lo_lat, hi_lat = min(lats), max(lats)
    lo_lon, hi_lon = min(lons), max(lons)
    w, h = hi_lon - lo_lon, hi_lat - lo_lat
    spec = {
        "a": box(lo_lon + 0.2 * w, lo_lat + 0.2 * h, lo_lon + 0.6 * w, lo_lat + 0.6 * h),
        "b": box(lo_lon + 0.4 * w, lo_lat + 0.4 * h, lo_lon + 0.9 * w, lo_lat + 0.8 * h),
        "tri": {
            "type": "Polygon",
            "coordinates": [
                [
                    [lo_lon + 0.1 * w, lo_lat + 0.1 * h],
                    [lo_lon + 0.5 * w, lo_lat + 0.1 * h],
                    [lo_lon + 0.3 * w, lo_lat + 0.9 * h],
                    [lo_lon + 0.1 * w, lo_lat + 0.1 * h],
                ]
            ],
        },
    }
    reader = GribReader(path).with_shapes(spec, if_empty="skip")
    table = next(iter(reader)).get_data_in_shapes()
    shape_set = shapes.read(spec)
    expected = reference(shape_set, lats, lons)
    assert expected
    assert members(table) == expected
    # the value is the value of get_data at that point
    index = {}
    for k, (lat, lon) in enumerate(zip(lats, lons)):
        index[(lat, lon)] = k
    assert table["value"].to_pylist() == [values[index[(lat, lon)]] for _, lat, lon in expected]


def test_global_grid_matches_the_kernel_and_is_ordered_by_shape():
    reader, message = first(GLOBAL)
    lats, lons, values = grid_of(message)
    spec = {k: v for k, v in NORWAY_SHAPES.items() if k != "tiny"}
    shape_set = shapes.read(spec)
    axis_lat = lats[::720]
    axis_lon = lons[:720]
    ref = shapes.contains_regular(shape_set, axis_lat, axis_lon)
    table = next(iter(GribReader(GLOBAL).with_shapes(spec, if_empty="skip"))).get_data_in_shapes()
    assert table["shape_id"].to_pylist() == ref["shape_id"].to_pylist()
    assert table["shape_id"].to_pylist() == sorted(table["shape_id"].to_pylist())
    points = ref["point_index"].to_pylist()
    assert table["latitude"].to_pylist() == [lats[i] for i in points]
    assert table["longitude"].to_pylist() == [lons[i] for i in points]
    assert table["value"].to_pylist() == [values[i] for i in points]
    # a point in several shapes appears once for each
    per_point = {}
    for i in points:
        per_point[i] = per_point.get(i, 0) + 1
    assert max(per_point.values()) >= 2


def test_non_global_regular_grid_with_conversions():
    spec = NORWAY_SHAPES["a"]
    plain = next(iter(GribReader(NORWAY).with_shapes(spec))).get_data_in_shapes()
    message = next(iter(GribReader(NORWAY)))
    converted = (
        GribReader(NORWAY)
        .with_shapes(spec)
        .with_conversions(
            pa.table({
                "parameterId": [message.get_parameter_id()],
                "addition_value": [None],
                "subtraction_value": [273.15],
                "multiplication_value": [None],
                "division_value": [None],
                "ceiling_value": [None],
            })
        )
    )
    table = next(iter(converted)).get_data_in_shapes()
    assert table.num_rows == plain.num_rows > 0
    for a, b in zip(plain["value"].to_pylist(), table["value"].to_pylist()):
        assert b == pytest.approx(a - 273.15)


# ---- if_empty ------------------------------------------------------------------------------------------------------


def test_if_empty_nearest_gives_the_nearest_grid_point_and_skip_drops_it():
    _, message = first(NORWAY)
    lats, lons, values = grid_of(message)
    tiny = NORWAY_SHAPES["tiny"]
    nearest = next(iter(GribReader(NORWAY).with_shapes(tiny))).get_data_in_shapes()
    skipped = next(iter(GribReader(NORWAY).with_shapes(tiny, if_empty="skip"))).get_data_in_shapes()
    assert skipped.num_rows == 0
    assert skipped.schema.names == nearest.schema.names
    assert nearest.num_rows == 1
    # the representative point is the vertex mean of the exterior ring
    rlat, rlon = shapes.representative_points(shapes.read(tiny))
    best = min(range(len(lats)), key=lambda k: (lats[k] - rlat[0]) ** 2 + (lons[k] - rlon[0]) ** 2)
    assert nearest["latitude"].to_pylist() == [lats[best]]
    assert nearest["longitude"].to_pylist() == [lons[best]]
    assert nearest["value"].to_pylist() == [values[best]]


def test_empty_shapes_keep_their_place_in_the_order():
    spec = {"first": box(7.2, 58.0, 8.4, 58.5), "tiny": NORWAY_SHAPES["tiny"], "last": box(8.0, 58.2, 9.0, 58.7)}
    table = next(iter(GribReader(NORWAY).with_shapes(spec))).get_data_in_shapes()
    ids = table["shape_id"].to_pylist()
    assert ids == sorted(ids)
    assert ids.count(1) == 1
    assert set(ids) == {0, 1, 2}


def test_shape_outside_the_grid_stays_empty():
    spec = {"in": box(7.2, 58.0, 8.4, 58.5), "out": box(100.0, -10.0, 101.0, -9.0)}
    table = next(iter(GribReader(NORWAY).with_shapes(spec))).get_data_in_shapes()
    assert set(table["shape_id"].to_pylist()) == {0}
    # even when filtering is disabled (that is about locations)
    reader = GribReader(NORWAY).with_shapes(spec)
    reader._core.withEnabledStationFiltering(False)
    assert set(next(iter(reader)).get_data_in_shapes()["shape_id"].to_pylist()) == {0}


def test_every_shape_outside_the_grid_gives_zero_rows_with_the_schema():
    reader = GribReader(NORWAY).with_shapes(box(100.0, -10.0, 101.0, -9.0), cells="fraction")
    table = next(iter(reader)).get_data_in_shapes()
    assert table.num_rows == 0
    assert table.schema.names[:3] == ["shape_id", "shape", "fraction"]
    assert table.schema.field("value").type == pa.float64()


def test_reduced_grid_with_centres():
    spec = box(10.0, 70.0, 60.0, 85.0)
    messages = list(GribReader(OTHER))
    reduced = next(m for m in messages if m.try_get_key("gridType") == "reduced_gg")
    reader = GribReader(OTHER).with_shapes(spec, if_empty="skip")
    table = next(m for m in reader if m.try_get_key("gridType") == "reduced_gg").get_data_in_shapes()
    lats, lons, _ = grid_of(reduced)
    assert members(table) == reference(shapes.read(spec), lats, lons)
    assert table.num_rows > 0


# ---- cells ---------------------------------------------------------------------------------------------------------


def test_touched_and_fraction_on_a_regular_grid_match_the_kernel():
    _, message = first(NORWAY)
    lats, lons, _ = grid_of(message)
    axis_lat = lats[::49]
    axis_lon = lons[:49]
    spec = {k: v for k, v in NORWAY_SHAPES.items() if k != "tiny"}
    shape_set = shapes.read(spec)
    for cells in ("touched", "fraction"):
        ref = shapes.contains_regular(shape_set, axis_lat, axis_lon, cells=cells)
        table = next(iter(GribReader(NORWAY).with_shapes(spec, cells=cells, if_empty="skip"))).get_data_in_shapes()
        assert table["shape_id"].to_pylist() == ref["shape_id"].to_pylist()
        assert table["latitude"].to_pylist() == [lats[i] for i in ref["point_index"].to_pylist()]
        assert ("fraction" in table.schema.names) == (cells == "fraction")
        if cells == "fraction":
            assert table["fraction"].to_pylist() == ref["fraction"].to_pylist()
    centres = next(iter(GribReader(NORWAY).with_shapes(spec, if_empty="skip"))).get_data_in_shapes()
    touched = next(iter(GribReader(NORWAY).with_shapes(spec, cells="touched", if_empty="skip"))).get_data_in_shapes()
    assert set(members(centres)) <= set(members(touched))
    assert touched.num_rows > centres.num_rows


def test_touched_and_fraction_on_a_lambert_grid_match_the_kernel():
    _, message = first(LAMBERT)
    lats, lons, _ = grid_of(message)
    ni, nj = message.try_get_key("Ni"), message.try_get_key("Nj")
    lo_lat, hi_lat, lo_lon, hi_lon = min(lats), max(lats), min(lons), max(lons)
    spec = box(
        lo_lon + 0.3 * (hi_lon - lo_lon), lo_lat + 0.3 * (hi_lat - lo_lat),
        lo_lon + 0.7 * (hi_lon - lo_lon), lo_lat + 0.7 * (hi_lat - lo_lat),
    )  # fmt: skip
    shape_set = shapes.read(spec)
    ref = shapes.contains(shape_set, lats, lons, cells="fraction", shape=(nj, ni))
    table = next(iter(GribReader(LAMBERT).with_shapes(spec, cells="fraction"))).get_data_in_shapes()
    points = ref["point_index"].to_pylist()
    assert table.num_rows == len(points) > 0
    assert table["latitude"].to_pylist() == [lats[i] for i in points]
    assert table["fraction"].to_pylist() == ref["fraction"].to_pylist()


def test_touched_needs_a_structured_grid():
    reader = GribReader(OTHER).with_shapes(box(10.0, 70.0, 60.0, 85.0), cells="touched")
    reduced = next(m for m in reader if m.try_get_key("gridType") == "reduced_gg")
    with pytest.raises(ValueError, match="cells='touched'/'fraction' needs a structured grid; use cells='centre'"):
        reduced.get_data_in_shapes()


# ---- errors and exclusion ------------------------------------------------------------------------------------------


def test_with_shapes_then_with_locations_raises():
    reader = GribReader(NORWAY).with_shapes(NORWAY_SHAPES["a"])
    with pytest.raises(ValueError) as e:
        reader.with_locations(pa.table({"lat": [58.0], "lon": [8.0]}))
    assert str(e.value) == NO_BOTH


def test_with_locations_then_with_shapes_raises():
    reader = GribReader(NORWAY).with_locations(pa.table({"lat": [58.0], "lon": [8.0]}))
    with pytest.raises(ValueError) as e:
        reader.with_shapes(NORWAY_SHAPES["a"])
    assert str(e.value) == NO_BOTH
    # the locations still work
    assert next(iter(reader)).get_data_with_locations().num_rows == 1


def test_option_errors():
    reader = GribReader(NORWAY)
    with pytest.raises(ValueError, match="^if_empty must be 'nearest' or 'skip'$"):
        reader.with_shapes(NORWAY_SHAPES["a"], if_empty="drop")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="^cells must be 'centre', 'touched' or 'fraction'$"):
        reader.with_shapes(NORWAY_SHAPES["a"], cells="all")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="No shapes given"):
        reader.with_shapes([])
    # nothing was set by the failed calls
    assert reader._shapes is None


def test_with_shapes_again_replaces_the_shapes():
    reader = GribReader(NORWAY).with_shapes(NORWAY_SHAPES["a"], if_empty="skip")
    first_table = next(iter(reader)).get_data_in_shapes()
    reader.with_shapes(NORWAY_SHAPES["b"], if_empty="skip")
    second = next(iter(reader)).get_data_in_shapes()
    assert members(first_table) != members(second)
    only_b = next(iter(GribReader(NORWAY).with_shapes(NORWAY_SHAPES["b"], if_empty="skip"))).get_data_in_shapes()
    assert members(second) == members(only_b)


def test_get_data_in_shapes_without_shapes_raises():
    message = next(iter(GribReader(NORWAY)))
    with pytest.raises(Exception, match="No shapes"):
        message.get_data_in_shapes()


# ---- the cache -----------------------------------------------------------------------------------------------------


def test_the_selection_is_built_once_per_grid():
    reader = GribReader(NORWAY).with_shapes(NORWAY_SHAPES["a"])
    tables = []
    for i, message in enumerate(reader):
        tables.append(message.get_data_in_shapes())
        if i == 4:
            break
    assert reader._core.locationCacheSize() == 1
    assert all(t["latitude"].equals(tables[0]["latitude"]) for t in tables)
    # the pass through columns are shared between the messages of a grid
    assert len(reader._passthrough) == 1
    reader.with_shapes(NORWAY_SHAPES["b"])
    assert reader._core.locationCacheSize() == 0
    assert not reader._passthrough


def test_each_grid_of_a_file_gets_its_own_selection():
    reader = GribReader(TESTS / "multi_version_multi_grids.grib").with_shapes(box(0.0, 40.0, 20.0, 60.0))
    tables = [m.get_data_in_shapes() for m in reader]
    # one per grid (the edition is part of the grid identity), not one per message
    assert 2 <= reader._core.locationCacheSize() < len(tables)
    assert len({t.num_rows for t in tables}) == 2


# ---- export --------------------------------------------------------------------------------------------------------


def test_to_parquet_writes_the_shape_rows(tmp_path):
    reader = GribReader(NORWAY).with_shapes(NORWAY_SHAPES["a"], properties=False)
    result = reader.to_parquet(tmp_path / "out", max_workers=2, single_file=True)
    assert result is not None
    files = list((tmp_path / "out").rglob("*.parquet")) or [tmp_path / "out"]
    table = pq.read_table(files[0]) if files[0].is_file() else pq.read_table(tmp_path / "out")
    assert {"shape_id", "shape", "latitude", "longitude", "value", "message_id"} <= set(table.schema.names)
    assert table.num_rows == GribReader(NORWAY).with_shapes(NORWAY_SHAPES["a"]).to_table().num_rows


def test_normalized_parquet_layout_is_refused_with_shapes(tmp_path):
    reader = GribReader(NORWAY).with_shapes(NORWAY_SHAPES["a"])
    with pytest.raises(ValueError, match="needs the whole grid"):
        reader.to_parquet(tmp_path / "out", layout="normalized")


def test_to_table_can_still_ask_for_the_whole_grid():
    reader = GribReader(NORWAY).with_shapes(NORWAY_SHAPES["a"])
    whole = reader.to_table(with_locations=False)
    assert "Values" in whole.schema.names or "value" in whole.schema.names
    assert "shape_id" not in whole.schema.names
