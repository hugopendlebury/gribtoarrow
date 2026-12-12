"""``TableReader`` (issue #43, phase 2): the long table written by ``GribReader.to_table()`` read back as fields.

The key test is the parity of ``TableReader(GribReader(f).to_table())`` with ``GribReader(f)`` for every location option
and every ``cells=`` of ``with_shapes``, in both column namings and with the longitudes as the file stores them and
normalised. What can not be the same, because the table does not hold it, is listed in ``same``: ``modelNo`` (GRIB:
the perturbation number, 0 here), ``forecast_date`` (the table has only the valid time) and the last digits of
``distance`` (C++ against Arrow arithmetic: about 1e-9 km).
"""

import random
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as pads
import pyarrow.parquet as pq
import pytest

from gribtoarrow import GribReader, TableField, TableReader, _core

HERE = Path(__file__).resolve().parent
AIFS = HERE / "ecmwfaifs6h.grib"
GEP = HERE / "gep01.t00z.pgrb2a.0p50.f003"
MISSING = HERE / "missing_values.grib"
LAMBERT = HERE / "lambert_small.grib2"
NORWAY = HERE / "norway.grb"

OPTIONS = [
    pytest.param({}, id="default"),
    pytest.param({"nearest": "valid"}, id="valid"),
    pytest.param({"neighbours": 4}, id="neighbours"),
    pytest.param({"neighbours": 4, "interpolate": "idw"}, id="idw"),
    pytest.param({"max_distance": 20.0}, id="max_distance"),
    pytest.param({"nearest": "valid", "neighbours": 3, "max_distance": 40.0}, id="valid_neighbours"),
]
DIFFERENT = ("modelNo", "forecast_date")


def box(lon0, lat0, lon1, lat1):
    return {"type": "Polygon", "coordinates": [[[lon0, lat0], [lon1, lat0], [lon1, lat1], [lon0, lat1], [lon0, lat0]]]}


def same(a: pa.Table, b: pa.Table, *, distance_tolerance=1e-6, idw=False):
    """``a`` and ``b`` (a GRIB result and a table result) hold the same: columns, types and values; except the
    columns the table can not know, the last digits of the distances and, with ``idw``, of the interpolated values
    (the sum of the weighted neighbours follows the order of equally distant ones, which an ulp can change)."""
    assert a.schema.names == b.schema.names
    assert a.schema.types == b.schema.types
    assert a.num_rows == b.num_rows
    for name in a.column_names:
        if name in DIFFERENT:
            continue
        if name == "distance":
            diff = pc.max(pc.abs(pc.subtract(a[name], b[name]))).as_py()
            assert diff is None or diff <= distance_tolerance
            assert a[name].null_count == b[name].null_count
            continue
        if idw and name == "value":
            assert a[name].null_count == b[name].null_count
            diff = pc.max(pc.abs(pc.subtract(a[name], b[name]))).as_py()
            # relative to the values: the weighted sum follows the order of equal distances (a few hundred ulps of
            # an 8997 value is 1.2e-9 on Windows)
            scale = pc.max(pc.abs(a[name])).as_py() or 1.0
            assert diff is None or diff <= 1e-12 * scale
            continue
        assert a[name].equals(b[name]), name


def locations_for(table: pa.Table, n=200, seed=3):
    """Random locations around the extent of the grid (some outside it)."""
    rng = random.Random(seed)
    lat = table.column(table.column_names[-3]).to_pylist()
    lon = table.column(table.column_names[-2]).to_pylist()
    lat0, lat1, lon0, lon1 = min(lat), max(lat), min(lon), max(lon)
    return pa.table(
        {
            "name": [f"p{i}" for i in range(n)],
            "lat": [rng.uniform(lat0 - 2, lat1 + 2) for _ in range(n)],
            "lon": [rng.uniform(lon0 - 2, lon1 + 2) for _ in range(n)],
        }
    )


def shape_for(table: pa.Table):
    lat = table.column(table.column_names[-3]).to_pylist()
    lon = table.column(table.column_names[-2]).to_pylist()
    lat0, lat1, lon0, lon1 = min(lat), max(lat), min(lon), max(lon)
    w, h = lon1 - lon0, lat1 - lat0
    return {
        "a": box(lon0 + 0.2 * w, lat0 + 0.2 * h, lon0 + 0.6 * w, lat0 + 0.7 * h),
        "b": box(lon0 + 0.5 * w, lat0 + 0.4 * h, lon0 + 0.9 * w, lat0 + 0.8 * h),
    }


def to_360(table: pa.Table) -> pa.Table:
    """The table with its longitudes in 0..360, as a file of such a grid (GFS, ECMWF oper) stores them."""
    name = "Longitudes" if "Longitudes" in table.column_names else "longitude"
    lon = table[name]
    wrapped = pc.if_else(pc.less(lon, 0.0), pc.add(lon, 360.0), lon)
    return table.set_column(table.schema.get_field_index(name), name, wrapped)


@pytest.fixture(scope="module")
def tables():
    """The long table of AIFS (a global 0.25 degree grid, longitudes -180..180 in its file) in every naming: with the
    longitudes normalised, and moved to 0..360 (the rows stay in grid order, so the longitude axis wraps in the middle)."""
    out = {}
    for names in ("legacy", "v1"):
        out[(names, "normalised")] = GribReader(str(AIFS)).to_table(names=names)
        out[(names, "file")] = to_360(out[(names, "normalised")])
    return out


# ---- parity with GribReader -------------------------------------------------------------------------------------------


def test_to_table_is_the_table_it_was_made_from(tables):
    for (names, longitudes), table in tables.items():
        result = TableReader(table, names=names, longitudes=longitudes).to_table()
        assert result.schema.equals(table.schema)
        assert result.equals(table)


@pytest.mark.parametrize("names", ["legacy", "v1"])
def test_the_output_longitudes_do_not_depend_on_the_input_ones(tables, names):
    column = "Longitudes" if names == "legacy" else "longitude"
    wrapped = TableReader(tables[(names, "file")], names=names, longitudes="normalised").to_table()
    assert wrapped.equals(TableReader(tables[(names, "normalised")], names=names).to_table())
    # "both" adds the longitude of the table as it is
    both = TableReader(tables[(names, "file")], names=names, longitudes="both").to_table()
    extra = "FileLongitudes" if names == "legacy" else "file_longitude"
    assert both.drop_columns([extra]).equals(wrapped)
    assert both[extra].equals(tables[(names, "file")][column])
    # "file" is the longitude column as the table holds it
    wrapped = TableReader(tables[(names, "file")], names=names, longitudes="file").to_table()
    assert pc.max(wrapped[column]).as_py() > 180
    assert wrapped.equals(tables[(names, "file")])


@pytest.mark.parametrize("options", OPTIONS)
@pytest.mark.parametrize("names", ["legacy", "v1"])
@pytest.mark.parametrize("longitudes", ["normalised", "file"])
def test_locations_equal_grib_reader(tables, options, names, longitudes):
    table = tables[(names, longitudes)]
    locations = locations_for(tables[("legacy", "normalised")])
    expected = GribReader(str(AIFS), names=names).with_locations(locations, **options).to_table()
    result = TableReader(table, names=names).with_locations(locations, **options).to_table()
    assert expected.num_rows > 0
    same(expected, result, idw=options.get("interpolate") == "idw")


@pytest.mark.parametrize("cells", ["centre", "touched", "fraction"])
@pytest.mark.parametrize("names", ["legacy", "v1"])
@pytest.mark.parametrize("longitudes", ["normalised", "file"])
def test_shapes_equal_grib_reader(tables, cells, names, longitudes):
    spec = shape_for(tables[("legacy", "normalised")])
    expected = GribReader(str(AIFS), names=names).with_shapes(spec, cells=cells).to_table()
    result = TableReader(tables[(names, longitudes)], names=names).with_shapes(spec, cells=cells).to_table()
    assert expected.num_rows > 0
    same(expected, result)


def test_a_regular_grid_is_recovered_from_the_table(tables):
    reader = TableReader(tables[("legacy", "normalised")])
    (grid,) = reader._all_grids()
    assert grid.axes is not None and grid.shape == (721, 1440) and grid.axes.lat_major
    # the +-180 seam of the normalised longitudes does not hide the axis
    lon = grid.axes.lon.to_pylist()
    assert lon == sorted(lon) and lon[-1] - lon[0] > 359
    (wrapped,) = TableReader(tables[("legacy", "file")])._all_grids()
    assert wrapped.axes is not None and wrapped.axes.lon.to_pylist()[0] == 180.0


def test_longitude_major_rows_give_the_same_result(tables):
    table = tables[("legacy", "normalised")]
    order = pc.sort_indices(table, [("Longitudes", "ascending"), ("Latitudes", "ascending")])
    swapped = table.take(order)
    (grid,) = TableReader(swapped)._all_grids()
    assert grid.axes is not None and not grid.axes.lat_major and grid.shape == (1440, 721)
    locations = locations_for(tables[("legacy", "normalised")])
    expected = TableReader(table).with_locations(locations, nearest="valid").to_table()
    result = TableReader(swapped).with_locations(locations, nearest="valid").to_table()
    same(expected, result)
    spec = shape_for(tables[("legacy", "normalised")])
    # the rows of a shape follow the order of the grid points of the table: compare them by point
    order = [("shape_id", "ascending"), ("latitude", "ascending"), ("longitude", "ascending")]
    a = TableReader(table).with_shapes(spec, cells="fraction").to_table()
    b = TableReader(swapped).with_shapes(spec, cells="fraction").to_table()
    assert a.num_rows == b.num_rows > 0
    same(a.take(pc.sort_indices(a, order)), b.take(pc.sort_indices(b, order)))


def null_missing(table: pa.Table) -> pa.Table:
    """The table with the placeholder of the missing values (9999) turned to null, as a database would hold them."""
    values = pc.if_else(pc.equal(table["Values"], 9999.0), pa.scalar(None, pa.float64()), table["Values"])
    return table.set_column(table.schema.get_field_index("Values"), "Values", values)


def test_missing_values_are_null_in_a_table():
    # GribReader.to_table() gives null at the points missing under a bitmap (#78), as the located results do, so a
    # table of it gives the results of GRIB with nearest="valid" too, with no placeholder to clean first
    table = GribReader(str(MISSING)).where(variable="tprate").to_table()
    assert table["Values"].null_count > 0 and pc.max(table["Values"]).as_py() != 9999.0
    locations = locations_for(table, n=300)
    for options in ({}, {"nearest": "valid"}, {"neighbours": 4, "nearest": "valid"}, {"neighbours": 4, "interpolate": "idw"}):
        expected = GribReader(str(MISSING)).where(variable="tprate").with_locations(locations, **options).to_table()
        result = TableReader(table).with_locations(locations, **options).to_table()
        same(expected, result, idw="interpolate" in options)
    spec = shape_for(table)
    same(
        GribReader(str(MISSING)).where(variable="tprate").with_shapes(spec).to_table(),
        TableReader(table).with_shapes(spec).to_table(),
    )


def test_the_radius_of_the_distances():
    # 10u of this file is on a sphere of radius 6367.47 km, tprate on 6371.229 km; the table does not say, radius= does
    table = null_missing(GribReader(str(MISSING)).where(variable="10u").to_table())
    locations = locations_for(table, n=50)
    expected = GribReader(str(MISSING)).where(variable="10u").with_locations(locations).to_table()
    result = TableReader(table, radius=6367.47).with_locations(locations).to_table()
    same(expected, result)
    default = TableReader(table).with_locations(locations).to_table()
    assert pc.max(pc.abs(pc.subtract(default["distance"], expected["distance"]))).as_py() > 1e-4
    assert expected["nearestlatitude"].equals(default["nearestlatitude"])


# ---- fields ----------------------------------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def gep():
    """Eight fields of the global 0.5 degree ensemble file: two variables on four pressure levels."""
    reader = GribReader(str(GEP)).where(variable=["t", "gh"], level=[500, 850, 925, 1000])
    return reader.to_table()


def test_fields_are_grouped_in_order_of_first_appearance(gep):
    grib = list(GribReader(str(GEP)).where(variable=["t", "gh"], level=[500, 850, 925, 1000]))
    reader = TableReader(gep)
    fields = list(reader)
    assert len(reader) == len(fields) == len(grib) == 8
    for field, message in zip(fields, grib):
        assert isinstance(field, TableField)
        assert field.variable == message.variable
        assert field.level == message.level
        assert field.level_type == message.level_type
        assert field.step == message.step
        assert field.valid_time == message.valid_time
        assert field.field_id == message.get_grib_message_id()
        assert field.get_data().equals(message.get_data())


def test_fields_share_one_grid(gep):
    reader = TableReader(gep)
    assert len({field.grid_id for field in reader}) == 1
    locations = locations_for(gep, n=50)
    result = reader.with_locations(locations).to_table()
    assert result.num_rows > 0
    assert reader.location_cache_info() == {"grids": 1, "builds": 1}
    expected = GribReader(str(GEP)).where(variable=["t", "gh"], level=[500, 850, 925, 1000]).with_locations(locations).to_table()
    same(expected, result)


def test_rows_of_a_field_need_not_be_contiguous(gep):
    # the rows of the fields interleaved (row i goes to the group i % 8): each field gets its rows back, in their order
    order = pc.sort_indices(pa.array([i % 8 for i in range(gep.num_rows)], pa.int64()))
    shuffled = gep.take(order)
    fields = list(TableReader(shuffled))
    assert len(fields) == 8
    assert sum(f.get_data().num_rows for f in fields) == gep.num_rows


def test_interleaved_fields_are_regrouped():
    table = GribReader(str(MISSING)).to_table()
    n = table.num_rows // 2
    # alternate the rows of the two messages: a regular grid is only found again if each keeps its own row order
    order = pa.array([i // 2 + (i % 2) * n for i in range(2 * n)], pa.int64())
    mixed = table.take(order)
    fields = list(TableReader(mixed))
    assert [f.variable for f in fields] == ["10u", "tprate"]
    assert fields[0].get_data()["Values"].to_pylist() == table["Values"].to_pylist()[:n]


def test_where_filters_fields(gep):
    def run(reader, **selection):
        return reader.where(**selection).to_table()

    for selection in (
        {"variable": "t"},
        {"variable": ["t", "gh"], "level": 500},
        {"level": [500, 850]},
        {"level_type": "isobaricInhPa", "variable": "gh"},
        {"step": 3},
        {"variable": "nothing"},
    ):
        expected = run(GribReader(str(GEP)).where(variable=["t", "gh"], level=[500, 850, 925, 1000]), **selection)
        assert run(TableReader(gep), **selection).equals(expected), selection
    valid = next(iter(TableReader(gep))).valid_time
    assert TableReader(gep).where(valid_time=slice(valid, None)).to_table().num_rows == gep.num_rows
    assert TableReader(gep).where(valid_time=slice(None, valid)).to_table().num_rows == 0
    with_locations = TableReader(gep).where(level=500).with_locations(locations_for(gep, n=10)).to_table()
    assert set(with_locations["datetime"].to_pylist()) == {valid}


def test_an_empty_selection_has_the_columns_of_a_full_result(gep):
    locations = locations_for(gep, n=10)
    full = TableReader(gep).with_locations(locations, neighbours=2).to_table()
    empty = TableReader(gep).where(variable="none").with_locations(locations, neighbours=2).to_table()
    assert empty.num_rows == 0 and empty.schema.equals(full.schema)
    spec = shape_for(gep)
    full = TableReader(gep).with_shapes(spec, cells="fraction").to_table()
    empty = TableReader(gep).where(variable="none").with_shapes(spec, cells="fraction").to_table()
    assert empty.num_rows == 0 and empty.schema.equals(full.schema)
    assert TableReader(gep).where(variable="none").to_table().schema.equals(gep.schema)


def test_a_table_without_rows():
    empty = GribReader(str(AIFS)).where(variable="none").to_table()
    assert empty.num_rows == 0
    reader = TableReader(empty)
    assert len(reader) == 0 and list(reader) == []
    assert reader.to_table().schema.equals(empty.schema)


def test_field_by(gep):
    reader = TableReader(gep, field_by=["shortName", "level"])
    assert len(reader) == 8
    assert reader.field_by == ("shortName", "level")
    # fewer columns merge fields: one field per variable, with the rows of its levels one after the other
    merged = TableReader(gep, field_by=["shortName"])
    assert len(merged) == 2
    assert sorted(f.variable for f in merged) == ["gh", "t"]
    # no grouping column: the whole table is a field
    plain = TableReader(gep.select(["Latitudes", "Longitudes", "Values"]).slice(0, 100))
    (field,) = list(plain)
    assert field.variable == "" and field.level is None and field.valid_time is None and field.field_id == 0
    assert field.get_data().num_rows == 100


def test_field_by_unknown_column(gep):
    with pytest.raises(ValueError, match="nope"):
        TableReader(gep, field_by=["nope"])
    with pytest.raises(ValueError, match="field_by"):
        TableReader(gep, field_by=["shortName", "nope", "other"])


def test_the_v1_aliases_of_the_identifying_columns(gep):
    renamed = gep.rename_columns(
        [{"shortName": "variable", "typeOfLevel": "level_type", "datetime": "valid_time"}.get(c, c) for c in gep.column_names]
    )
    reader = TableReader(renamed)
    assert len(reader) == 8
    field = next(iter(reader))
    assert (field.variable, field.level_type) == ("gh", "isobaricInhPa")
    assert [f.valid_time for f in reader] == [f.valid_time for f in TableReader(gep)]
    assert reader.to_table().equals(gep)


def test_the_longitude_of_the_file_column_is_ignored():
    both = GribReader(str(AIFS)).to_table(longitudes="both")
    assert "FileLongitudes" in both.column_names
    reader = TableReader(both)
    result = reader.to_table(longitudes="both")
    assert result.column_names == both.column_names
    assert result.equals(both)


# ---- the input -------------------------------------------------------------------------------------------------------


class Stream:
    """Anything with ``__arrow_c_stream__``."""

    def __init__(self, table):
        self.table = table

    def __arrow_c_stream__(self, requested_schema=None):
        return self.table.__arrow_c_stream__(requested_schema)


def test_every_kind_of_source(tmp_path, gep):
    locations = locations_for(gep, n=20)
    expected = TableReader(gep).with_locations(locations).to_table()

    file = tmp_path / "gep.parquet"
    pq.write_table(gep, file)
    directory = tmp_path / "export"
    GribReader(str(GEP)).where(variable=["t", "gh"], level=[500, 850, 925, 1000]).to_parquet(str(directory))

    sources = {
        "table": gep,
        "file": file,
        "file_str": str(file),
        "directory": directory,
        "dataset": pads.dataset(str(file), format="parquet"),
        "scanner": pads.dataset(str(file), format="parquet").scanner(),
        "batches": gep.to_reader(),
        "stream": Stream(gep),
        "record_batch": pa.RecordBatch.from_pylist(gep.slice(0, 5).to_pylist()),
    }
    for name, source in sources.items():
        if name == "record_batch":
            assert len(TableReader(source)) == 1
            continue
        result = TableReader(source).with_locations(locations).to_table()
        assert result.num_rows == expected.num_rows, name
        if name != "directory":  # to_parquet may order its files differently
            same(expected, result)
        else:
            assert sorted(result["message_id"].to_pylist()) == sorted(expected["message_id"].to_pylist())


def test_a_dataset_reads_only_the_columns_it_needs(tmp_path, gep):
    extra = gep.append_column("other", pa.array(range(gep.num_rows), pa.int64()))
    file = tmp_path / "extra.parquet"
    pq.write_table(extra, file)
    reader = TableReader(pads.dataset(str(file), format="parquet"))
    assert "other" not in reader.to_table().column_names
    assert len(reader) == 8


def test_bad_tables():
    with pytest.raises(ValueError, match="grid coordinate"):
        TableReader(pa.table({"a": [1.0], "Values": [1.0]}))
    # a table without a value column is allowed (see test_table_columns.py)
    TableReader(pa.table({"Latitudes": [1.0], "Longitudes": [1.0]}))
    with pytest.raises(ValueError, match="radius"):
        TableReader(pa.table({"latitude": [1.0], "longitude": [1.0], "value": [1.0]}), radius=-1)


def test_a_location_before_locations_or_both(gep):
    reader = TableReader(gep)
    reader.with_shapes(shape_for(gep))
    with pytest.raises(ValueError, match="can not be used together"):
        reader.with_locations(locations_for(gep, n=5))
    reader = TableReader(gep).with_locations(locations_for(gep, n=5))
    with pytest.raises(ValueError, match="can not be used together"):
        reader.with_shapes(shape_for(gep))
    with pytest.raises(ValueError, match="neighbours"):
        TableReader(gep).with_locations(locations_for(gep, n=5), neighbours=0)
    with pytest.raises(ValueError, match="idw"):
        TableReader(gep).with_locations(locations_for(gep, n=5), interpolate="idw")


def test_local_time(gep):
    pytest.importorskip("tzfpy")
    locations = locations_for(gep, n=20)
    expected = GribReader(str(GEP)).where(variable="t", level=500).with_locations(locations, local_time=True).to_table()
    result = TableReader(gep).where(variable="t", level=500).with_locations(locations, local_time=True).to_table()
    same(expected, result)
    assert result.column_names[-2:] == ["timezone", "local_datetime"]


# ---- a grid which is not regular -------------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def lambert():
    return GribReader(str(LAMBERT)).to_table()


def test_curvilinear_grid_has_no_axes(lambert):
    reader = TableReader(lambert)
    grids = reader._all_grids()
    assert len(grids) == 2  # the file has two grids
    assert all(g.axes is None and g.shape == (g.size,) for g in grids)


def test_curvilinear_locations_equal_grib_reader(lambert):
    rng = random.Random(5)
    lat = lambert["Latitudes"].to_pylist()
    lon = lambert["Longitudes"].to_pylist()
    pick = [rng.randrange(len(lat)) for _ in range(150)]
    # points on the grid, between the points, and far outside it
    locations = pa.table(
        {
            "name": [f"p{i}" for i in range(180)],
            "lat": [lat[i] + 0.004 for i in pick] + [lat[0] + 20 + i for i in range(30)],
            "lon": [lon[i] - 0.004 for i in pick] + [lon[0] + 30 + i for i in range(30)],
        }
    )
    for options in ({}, {"nearest": "valid"}, {"neighbours": 3}, {"neighbours": 3, "interpolate": "idw"}, {"max_distance": 3.0}):
        expected = GribReader(str(LAMBERT)).with_locations(locations, **options).to_table()
        result = TableReader(lambert).with_locations(locations, **options).to_table()
        assert expected.num_rows > 0
        same(expected, result, idw="interpolate" in options)


def test_curvilinear_centre_shapes_equal_grib_reader(lambert):
    spec = shape_for(lambert)
    expected = GribReader(str(LAMBERT)).with_shapes(spec).to_table()
    result = TableReader(lambert).with_shapes(spec).to_table()
    assert expected.num_rows > 0
    same(expected, result)


@pytest.mark.parametrize("cells", ["touched", "fraction"])
def test_curvilinear_grid_rejects_cells_which_need_a_structure(lambert, cells):
    reader = TableReader(lambert)
    with pytest.raises(ValueError, match="no grid structure"):
        reader.with_shapes(shape_for(lambert), cells=cells)
    assert reader._shapes is None  # the failed call left no shapes behind
    reader.with_shapes(shape_for(lambert))  # centre still works
    assert reader.to_table().num_rows > 0


def test_a_cropped_regular_grid_without_every_combination_is_unstructured(tables):
    table = tables[("legacy", "normalised")]
    holes = table.slice(0, 40000).take(pa.array([i for i in range(40000) if i % 7], pa.int64()))
    (grid,) = TableReader(holes)._all_grids()
    assert grid.axes is None
    with pytest.raises(ValueError, match="no grid structure"):
        TableReader(holes).with_shapes(shape_for(table), cells="touched")


# ---- against the Zarr reader on the same grid (the reference of the Python path) ----------------------------------------


@pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")
def test_same_rows_as_zarr_reader_on_a_zarr_grid():
    from test_zarr_reader import open_store

    zarr = open_store("era5_like_v2")
    table = zarr.where(variable="2m_temperature").to_table()
    assert len(set(table["datetime"].to_pylist())) > 1  # several fields on one grid
    reader = TableReader(table)
    assert len(reader) == len(set(table["datetime"].to_pylist())) and len(reader._all_grids()) == 1
    locations = locations_for(table, n=60)
    for options in ({}, {"nearest": "valid"}, {"neighbours": 4}, {"neighbours": 4, "interpolate": "idw"}):
        expected = open_store("era5_like_v2").where(variable="2m_temperature").with_locations(locations, **options).to_table()
        result = TableReader(table).with_locations(locations, **options).to_table()
        assert expected.num_rows > 0
        same(expected, result, idw="interpolate" in options)
    spec = shape_for(table)
    for cells in ("centre", "touched", "fraction"):
        expected = open_store("era5_like_v2").where(variable="2m_temperature").with_shapes(spec, cells=cells).to_table()
        result = TableReader(table).with_shapes(spec, cells=cells).to_table()
        assert expected.num_rows > 0
        assert expected.equals(result), cells
