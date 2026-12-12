"""TableReader on query results (issue #43, after phase 4).

The footer metadata of an export does not survive a query (DuckDB, polars, a database), so the attributes travel as data:

* ``to_table`` / ``to_parquet(identity_columns=True)`` write the run and the member as columns (``forecast_date``,
  ``modelNo``);
* ``TableReader(..., grids=...)`` / ``open_table(..., grids=...)`` take a small grid table (``grid_id``, ``key``,
  ``gridType``, ``Ni``, ``Nj``, ``radius_km``), which ``to_parquet(layout="normalized")`` writes under ``grids/`` and
  ``gribtoarrow.export_grids`` makes from the footers of any export;
* ``open_table(values=..., grid=..., grids=...)`` reads the two parts of a normalized export from two queries.
"""

import datetime
import decimal as decimal_module
import json
import math
import random
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as pads
import pyarrow.parquet as pq
import pytest
from arrow_versions import as_read
from test_table_metadata import (
    GFS_00Z,
    GFS_06Z,
    LAMBERT,
    MULTI,
    canon,
    count,
    export,
    footer,
    same,
)
from test_table_reader import locations_for, shape_for

import gribtoarrow
from gribtoarrow import GribReader, TableReader, export_grids, open_table
from gribtoarrow._gridmeta import GRID_TABLE_COLUMNS, GRIDS_KEY, MESSAGES_KEY

HERE = Path(__file__).resolve().parent
REGULAR = HERE / "windows_gfs_f009.grib2"
ECMWF = HERE / "windows_temperature_ecmwf.grib2"

LAYOUTS = ["long", "single_file", "partitioned", "normalized"]
IDENTITY = ["forecast_date", "modelNo"]


def without(table: pa.Table, *names: str) -> pa.Table:
    return table.drop_columns([n for n in names if n in table.column_names])


def stripped(table: pa.Table) -> pa.Table:
    """``table`` as a query result: no schema metadata."""
    return table.replace_schema_metadata(None)


def fields(reader) -> int:
    """The number of fields the reader iterates (``len`` of a TableReader ignores ``where``)."""
    return sum(1 for _ in reader)


def with_column(grids: pa.Table, name: str, values, type_=pa.int64()) -> pa.Table:
    """``grids`` with the column ``name`` set to ``values`` (one for every row if a scalar)."""
    if not isinstance(values, list):
        values = [values] * grids.num_rows
    return grids.set_column(grids.column_names.index(name), name, pa.array(values, type_))


def swapped_shape(grids: pa.Table) -> pa.Table:
    """The grid table with Ni and Nj the wrong way round (the grids are 60 x 50)."""
    return with_column(with_column(grids, "Ni", 50), "Nj", 60)


def located(reader, table, n=100):
    return reader.with_locations(locations_for(table, n=n)).to_table()


def two_runs(tmp_path) -> Path:
    both = tmp_path / "both.grib2"
    both.write_bytes(GFS_00Z.read_bytes() + GFS_06Z.read_bytes())
    return both


def parts(path) -> tuple[pa.Table, pa.Table, pa.Table]:
    """The ``values/``, ``grid/`` and ``grids/`` tables of a normalized export, read as a query would give them."""
    path = Path(path)
    return (
        stripped(pq.read_table(path / "values")),
        stripped(pq.read_table(path / "grid")),
        stripped(pq.read_table(path / "grids")),
    )


# ---------------------------------------------------------------------------------------------------------------------
# 1. run and member as columns
# ---------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("names", ["legacy", "v1"])
def test_identity_columns_schema_and_values(names):
    table = GribReader(str(MULTI)).to_table(identity_columns=True, names=names)
    default = GribReader(str(MULTI)).to_table(names=names)
    assert table.column_names == [
        *default.column_names[: default.column_names.index("datetime") + 1],
        *IDENTITY,
        *default.column_names[default.column_names.index("datetime") + 1 :],
    ]
    assert table.schema.field("forecast_date").type == pa.timestamp("us")
    assert table.schema.field("modelNo").type == pa.uint8()
    assert table.drop_columns(IDENTITY).equals(default)
    # the values of the location results, which have had these columns all along
    spots = located(GribReader(str(MULTI)), default, n=30)
    wanted = {i: (f, m) for i, f, m in zip(*(spots[n].to_pylist() for n in ("message_id", "forecast_date", "modelNo")))}
    got = {
        i: (f, m)
        for i, f, m in zip(*(table[n].to_pylist() for n in ("message_id", "forecast_date", "modelNo")))
    }
    assert {i: got[i] for i in wanted} == wanted
    assert {m for _, m in got.values()} == {1, 2}
    assert {f for f, _ in got.values()} == {datetime.datetime(2024, 3, 15)}


def test_the_default_schema_does_not_change(tmp_path):
    table = GribReader(str(LAMBERT)).to_table()
    assert not set(IDENTITY) & set(table.column_names)
    result = GribReader(str(LAMBERT)).to_parquet(str(tmp_path / "out"))
    assert not set(IDENTITY) & set(pq.read_schema(result.files[0]).names)


def test_the_location_and_shape_results_have_the_columns_already():
    table = GribReader(str(LAMBERT)).to_table()
    for configure in (
        lambda r: r.with_locations(locations_for(table, n=40)),
        lambda r: r.with_shapes(shape_for(table), cells="touched"),
    ):
        plain = configure(GribReader(str(LAMBERT))).to_table()
        with_identity = configure(GribReader(str(LAMBERT))).to_table(identity_columns=True)
        assert plain.equals(with_identity)
        assert with_identity.column_names.count("modelNo") == with_identity.column_names.count("forecast_date") == 1


def test_a_run_without_member_has_a_null_member():
    table = GribReader(str(GFS_00Z)).to_table(identity_columns=True)
    assert set(table["modelNo"].to_pylist()) <= {None, 0}
    assert set(table["forecast_date"].to_pylist()) == {datetime.datetime(2026, 1, 1, 0)}


def test_no_field_matched_still_gives_the_columns():
    empty = GribReader(str(LAMBERT)).where(shortName="nothing like it").to_table(identity_columns=True)
    full = GribReader(str(LAMBERT)).to_table(identity_columns=True)
    assert empty.num_rows == 0 and empty.schema == full.schema


@pytest.mark.parametrize("layout", ["long", "single_file", "normalized"])
def test_parquet_has_the_columns(tmp_path, layout):
    result = export(GribReader(str(MULTI)), tmp_path, layout, identity_columns=True)
    assert result.rows == GribReader(str(MULTI)).to_table().num_rows
    values = pq.read_table(Path(result.path) / "values") if layout == "normalized" else pq.read_table(result.path)
    assert set(IDENTITY) <= set(values.column_names)
    assert values.schema.field("forecast_date").type == pa.timestamp("us")
    assert values.schema.field("modelNo").type == pa.uint8()
    if layout == "normalized":
        assert not set(IDENTITY) & set(pq.read_table(Path(result.path) / "grid").column_names)
    # gribtoarrow:messages does not repeat what the columns hold (it still has the radius of each message)
    for name in result.files:
        for entry in json.loads(footer(name).get(MESSAGES_KEY, b"{}")).values():
            assert not set(IDENTITY) & set(entry)


def test_an_empty_export_has_the_columns(tmp_path):
    reader = GribReader(str(LAMBERT)).where(shortName="nothing like it")
    result = reader.to_parquet(str(tmp_path / "e.parquet"), single_file=True, identity_columns=True)
    assert set(IDENTITY) <= set(pq.read_table(result.path).column_names)


@pytest.mark.parametrize("key", IDENTITY)
def test_partition_by_the_identity_columns(tmp_path, key):
    result = GribReader(str(MULTI)).to_parquet(str(tmp_path / "out"), partition_by=[key], identity_columns=True)
    dirs = sorted(p.name for p in Path(result.path).iterdir())
    assert dirs and all(d.startswith(f"{key}=") for d in dirs)
    expected = GribReader(str(MULTI)).to_table(identity_columns=True)
    reader = TableReader(result.path)
    # the key is a column of the table again, with the type of the column (a time, or a number)
    assert len(reader) == count(MULTI)
    back = reader.to_table()
    assert back.num_rows == expected.num_rows
    if key == "modelNo":
        assert {f.member for f in reader} == {1, 2}
        assert sorted(d for d in dirs) == ["modelNo=1", "modelNo=2"]
        only = TableReader(result.path).where(modelNo=2)
        assert {f.member for f in only} == {2}
        assert fields(only) == len(GribReader(str(MULTI)).where(member=2).to_table()["message_id"].unique())
    else:
        assert {f.reference_time for f in reader} == {datetime.datetime(2024, 3, 15)}
        assert fields(TableReader(result.path).where(forecast_date=datetime.datetime(2024, 3, 15))) == count(MULTI)
        assert fields(TableReader(result.path).where(forecast_date=datetime.datetime(2024, 3, 16))) == 0


def test_a_key_the_reader_does_not_know_is_still_an_error(tmp_path):
    with pytest.raises(ValueError, match="not found"):
        GribReader(str(LAMBERT)).to_parquet(str(tmp_path / "out"), partition_by=["modelNo"])


def keys_of(reader):
    return {(f.variable, f.reference_time, f.member) for f in reader}


@pytest.mark.parametrize("layout", ["long", "normalized"])
def test_runs_and_members_stay_apart_without_message_id(tmp_path, layout):
    """The table of a query: no footers, no message_id; the run and the member are columns, so the fields are the
    same."""
    both = two_runs(tmp_path)
    for source in (MULTI, both):
        out = tmp_path / f"{layout}-{Path(source).stem}"
        out.mkdir()
        expected = GribReader(str(source)).to_table()
        result = export(GribReader(str(source)), out, layout, identity_columns=True)
        if layout == "long":
            reader = TableReader(without(stripped(pq.read_table(result.path)), "message_id"), grids=export_grids(result.path))
        else:
            values, grid, grids = parts(result.path)
            reader = open_table(values=without(values, "message_id"), grid=grid, grids=grids)
        if source == MULTI:
            # messages with the same keys (on one grid, or on two grids of a long table) cannot be told apart
            # without message_id: an error, not rows lost
            with pytest.raises(ValueError, match="repeat a point of their field"):
                keys_of(reader)
            continue
        assert keys_of(reader) == {
            (m.variable, m.reference_time, m.get_perturbation_number()) for m in GribReader(str(source))
        }
        assert len(reader) == count(source) == 4
        got = located(reader, expected)
        want = located(GribReader(str(source)), expected)
        assert set(zip(got["forecast_date"].to_pylist(), got["modelNo"].to_pylist())) == set(
            zip(want["forecast_date"].to_pylist(), want["modelNo"].to_pylist())
        )
        assert len(set(got["forecast_date"].to_pylist())) == 2
        same(canon(without(want, "message_id")), canon(without(got, "message_id")))


def test_where_by_run_and_member(tmp_path):
    result = export(GribReader(str(MULTI)), tmp_path, "long", identity_columns=True)
    table = without(stripped(pq.read_table(result.path)), "message_id")
    # the messages of MULTI repeat identities: the fields cannot be built without message_id
    with pytest.raises(ValueError, match="repeat a point of their field"):
        TableReader(table).where(modelNo=2).to_table()
    both = two_runs(tmp_path)
    result = export(GribReader(str(both)), tmp_path, "single_file", identity_columns=True)
    reader = TableReader(without(stripped(pq.read_table(result.path)), "message_id")).where(
        forecast_date=datetime.datetime(2026, 1, 1, 6)
    )
    assert fields(reader) == count(GFS_06Z)


def test_a_table_reader_writes_the_columns_too(tmp_path):
    result = export(GribReader(str(MULTI)), tmp_path, "long", identity_columns=True)
    got = TableReader(result.path).where(modelNo=2).to_table(identity_columns=True)
    assert set(got["modelNo"].to_pylist()) == {2}
    assert set(IDENTITY) <= set(got.column_names)
    plain = TableReader(result.path).where(modelNo=2).to_table()
    assert not set(IDENTITY) & set(plain.column_names)


# ---------------------------------------------------------------------------------------------------------------------
# 2. grids=
# ---------------------------------------------------------------------------------------------------------------------


def long_lambert(tmp_path):
    """The long Lambert export, its table as a query returns it (no metadata), and its grid table."""
    result = export(GribReader(str(LAMBERT)), tmp_path, "single_file")
    return stripped(pq.read_table(result.path)), export_grids(result.path), result


def test_grids_give_a_query_result_its_shape(tmp_path):
    table, grids, _ = long_lambert(tmp_path)
    full = GribReader(str(LAMBERT)).to_table()
    spec = shape_for(full)
    locations = locations_for(full, n=300)
    with pytest.raises(ValueError, match="no grid structure"):
        TableReader(table).with_shapes(spec, cells="touched")
    for cells in ("centre", "touched", "fraction"):
        expected = GribReader(str(LAMBERT)).with_shapes(spec, cells=cells).to_table()
        got = TableReader(table, grids=grids).with_shapes(spec, cells=cells).to_table()
        assert expected.num_rows > 0
        same(canon(expected), canon(got), skip=("modelNo", "forecast_date"))
    for options in ({}, {"nearest": "valid"}, {"neighbours": 4}):
        expected = GribReader(str(LAMBERT)).with_locations(locations, **options).to_table()
        got = TableReader(table, grids=grids).with_locations(locations, **options).to_table()
        assert expected.num_rows > 0
        same(canon(expected), canon(got), skip=("modelNo", "forecast_date"))


def test_the_grid_table_of_a_long_export(tmp_path):
    _, grids, result = long_lambert(tmp_path)
    assert grids.column_names == [n for n in GRID_TABLE_COLUMNS if n != "grid_id"]
    assert grids.schema.types == [pa.string(), pa.string(), pa.int64(), pa.int64(), pa.float64()]
    assert grids.num_rows == len(TableReader(result.path)._all_grids())
    assert set(grids["Ni"].to_pylist()) == {60} and set(grids["Nj"].to_pylist()) == {50}
    assert set(grids["gridType"].to_pylist()) == {"lambert"}


def test_grids_with_the_radius_change_the_distances(tmp_path):
    table, grids, _ = long_lambert(tmp_path)
    locations = locations_for(GribReader(str(LAMBERT)).to_table(), n=100)
    base = TableReader(table, grids=grids).with_locations(locations).to_table()
    smaller = with_column(grids, "radius_km", 3000.0, pa.float64())
    got = TableReader(table, grids=smaller).with_locations(locations).to_table()
    assert got["nearestlatitude"].equals(base["nearestlatitude"])
    for a, b in zip(got["distance"].to_pylist(), base["distance"].to_pylist()):
        assert a == pytest.approx(b * 3000.0 / 6371.229, rel=1e-9, abs=1e-9)
    assert max(got["distance"].to_pylist()) > 0


def test_precedence_of_the_arguments_over_grids_over_the_footers(tmp_path):
    table, grids, result = long_lambert(tmp_path)
    full = GribReader(str(LAMBERT)).to_table()
    spec = shape_for(full)
    locations = locations_for(full, n=100)

    def shapes(reader, cells="touched"):
        # (the run and the member are in the footers of the path, not in the table of a query)
        return canon(without(reader.with_shapes(spec, cells=cells).to_table(), *IDENTITY))

    right = shapes(TableReader(table, grids=grids))
    swapped = swapped_shape(grids)
    wrong = shapes(TableReader(table, grids=swapped))
    assert not wrong.equals(right)
    # grid_shape= wins over grids=
    assert shapes(TableReader(table, grids=swapped, grid_shape=(50, 60))).equals(right)
    # grids= wins over the footers (the path has them): the shape and the radius
    assert shapes(TableReader(result.path)).equals(right)
    assert shapes(TableReader(result.path, grids=swapped)).equals(wrong)
    thousand = pa.table({"key": grids["key"], "radius_km": pa.array([1000.0] * grids.num_rows)})
    near = TableReader(result.path, grids=thousand).with_locations(locations).to_table()
    default = TableReader(result.path).with_locations(locations).to_table()
    ratio = [a / b for a, b in zip(near["distance"].to_pylist(), default["distance"].to_pylist()) if b > 0]
    assert ratio and all(r == pytest.approx(1000.0 / 6371.229) for r in ratio)
    # a null of grids= is not an answer: the footers' shape is kept, only the radius is changed (the table has no Ni)
    assert shapes(TableReader(result.path, grids=thousand)).equals(right)
    # radius= wins over grids=
    arg = TableReader(result.path, grids=thousand, radius=2000.0).with_locations(locations).to_table()
    ratio = [a / b for a, b in zip(arg["distance"].to_pylist(), default["distance"].to_pylist()) if b > 0]
    assert all(r == pytest.approx(2000.0 / 6371.229) for r in ratio)


def test_grids_win_over_the_radius_of_a_message(tmp_path):
    """lambert_mixed_regular.grib has messages of two earth shapes on the same coordinates: the files say so for each
    message, the grid table says one radius for the grid, and it wins."""
    path = HERE / "lambert_mixed_regular.grib"
    result = GribReader(str(path)).to_parquet(str(tmp_path / "out"))
    table = GribReader(str(path)).to_table()
    locations = locations_for(table, n=60)
    radii = {m.radius_km for m in TableReader(result.path).table_metadata().messages.values()}
    assert len(radii) > 1
    grids = export_grids(result.path)
    forced = pa.table({"key": grids["key"], "radius_km": pa.array([5000.0] * grids.num_rows)})
    got = TableReader(result.path, grids=forced).with_locations(locations).to_table()
    ref = TableReader(result.path, radius=5000.0).with_locations(locations).to_table()
    same(canon(ref), canon(got))


@pytest.mark.parametrize(
    ("table", "message"),
    [
        (pa.table({"Ni": [60]}), "needs a 'grid_id' column"),
        (pa.table({"key": ["a"], "colour": ["red"]}), "unknown column.*colour"),
        (pa.table({"key": ["a"], "Ni": ["60"]}), "column 'Ni' must be an integer"),
        (pa.table({"key": ["a"], "Nj": [1.5]}), "column 'Nj' must be an integer"),
        (pa.table({"key": ["a"], "Ni": [True]}), "column 'Ni' must be an integer"),
        (pa.table({"key": [1]}), "column 'key' must be a string"),
        (pa.table({"grid_id": ["a"]}), "column 'grid_id' must be an integer"),
        (pa.table({"key": ["a"], "gridType": [3]}), "column 'gridType' must be a string"),
        (pa.table({"key": ["a"], "radius_km": [True]}), "column 'radius_km' must be a number"),
        (pa.table({"key": ["a"], "radius_km": ["6371"]}), "column 'radius_km' must be a number"),
        (pa.table({"key": ["a"], "radius_km": [-6371.0]}), "radius_km must be a positive"),
        (pa.table({"key": ["a"], "radius_km": [0.0]}), "radius_km must be a positive"),
        (pa.table({"key": ["a"], "radius_km": [math.nan]}), "radius_km must be a positive"),
        (pa.table({"key": ["a"], "Ni": [0]}), "Ni must be a positive"),
        (pa.table({"key": ["a"], "Nj": [-3]}), "Nj must be a positive"),
        (pa.table({"key": ["a", None], "Ni": [1, 2]}), "row 1 has neither"),
    ],
)
def test_bad_grid_tables_name_the_column(table, message):
    source = GribReader(str(LAMBERT)).to_table()
    with pytest.raises(ValueError, match=message):
        TableReader(source, grids=table)
    with pytest.raises(ValueError, match=message):
        open_table(source, grids=table)


def test_a_grid_table_may_have_only_some_columns_and_nulls():
    source = stripped(GribReader(str(LAMBERT)).to_table())
    only_ids = pa.table({"grid_id": pa.array([1, 2], pa.int32()), "radius_km": pa.array([1, None], pa.int8())})
    reader = TableReader(source, grids=only_ids)  # accepted: nothing matches a long table without keys
    assert len(reader) == count(LAMBERT)
    nothing = pa.table({"key": pa.array([], pa.string()), "Ni": pa.array([], pa.int64())})
    assert len(TableReader(source, grids=nothing)) == count(LAMBERT)
    all_null = pa.table({"key": ["x"], "Ni": pa.nulls(1), "radius_km": pa.nulls(1)})
    assert len(TableReader(source, grids=all_null)) == count(LAMBERT)
    decimal = pa.table({"key": ["x"], "radius_km": pa.array([decimal_module.Decimal("6371.00")], pa.decimal128(10, 2))})
    assert len(TableReader(source, grids=decimal)) == count(LAMBERT)
    dictionary = pa.table({"key": pa.array(["x"]).dictionary_encode(), "gridType": pa.array(["a"]).dictionary_encode()})
    assert len(TableReader(source, grids=dictionary)) == count(LAMBERT)


def test_duplicate_rows_are_merged_field_by_field(tmp_path):
    table, grids, _ = long_lambert(tmp_path)
    full = GribReader(str(LAMBERT)).to_table()
    spec = shape_for(full)
    locations = locations_for(full, n=100)
    base = canon(TableReader(table, grids=grids).with_shapes(spec, cells="touched").to_table())
    other = with_column(grids, "radius_km", 1234.0, pa.float64())
    twice = pa.concat_tables([grids, other])
    # the rows agree on the shape (kept), disagree on the radius (unknown: the default)
    reader = TableReader(table, grids=twice)
    assert canon(reader.with_shapes(spec, cells="touched").to_table()).equals(base)
    got = TableReader(table, grids=twice).with_locations(locations).to_table()
    default = TableReader(table, grid_shape=(50, 60)).with_locations(locations).to_table()
    assert canon(got).equals(canon(default))
    # they disagree on the shape: it is unknown
    other_shape = swapped_shape(grids)
    with pytest.raises(ValueError, match="no grid structure"):
        TableReader(table, grids=pa.concat_tables([grids, other_shape])).with_shapes(spec, cells="touched")


# ---------------------------------------------------------------------------------------------------------------------
# 3. export: grids/ and export_grids
# ---------------------------------------------------------------------------------------------------------------------


def test_the_normalized_export_writes_the_grid_table(tmp_path):
    result = GribReader(str(LAMBERT)).to_parquet(str(tmp_path / "out"), layout="normalized")
    assert sorted(p.name for p in Path(result.path).iterdir()) == ["grid", "grids", "values"]
    assert [p.name for p in (Path(result.path) / "grids").iterdir()] == ["grids.parquet"]
    grids = pq.read_table(Path(result.path) / "grids")
    assert grids.column_names == list(GRID_TABLE_COLUMNS)
    assert grids.schema.types == [pa.int64(), pa.string(), pa.string(), pa.int64(), pa.int64(), pa.float64()]
    reader = TableReader(result.path)
    footers = reader.table_metadata()
    assert set(grids["grid_id"].to_pylist()) == set(footers.by_id)
    for row in grids.to_pylist():
        info = footers.by_id[row["grid_id"]]
        assert (row["key"], row["gridType"], row["Ni"], row["Nj"], row["radius_km"]) == (
            info.key,
            info.grid_type,
            info.ni,
            info.nj,
            info.radius_km,
        )
    # grids/ is no part of the data: values/ and grid/ read as before, and the directory is detected as normalized
    assert pq.read_table(Path(result.path) / "values").num_rows == GribReader(str(LAMBERT)).to_table().num_rows
    assert pads.dataset(Path(result.path) / "values", format="parquet", partitioning="hive").count_rows() > 0
    assert len(reader) == count(LAMBERT)
    reader.to_table()
    assert reader._catalogue is not None
    # the side table is not listed with the data files
    assert not any("grids" in Path(f).parts[-2:-1] for f in result.files)


@pytest.mark.parametrize("layout", LAYOUTS)
def test_export_grids_of_every_layout(tmp_path, layout):
    result = export(GribReader(str(LAMBERT)), tmp_path, layout)
    grids = export_grids(result.path)
    assert grids.num_rows == len(TableReader(result.path)._all_grids())
    assert ("grid_id" in grids.column_names) == (layout == "normalized")
    if layout != "normalized":
        assert set(grids["key"].to_pylist()) == {g.grid_id for g in TableReader(result.path)._all_grids()}
    assert set(grids["gridType"].to_pylist()) == {"lambert"}
    # the same through a dataset, and as the table of a normalized export's footers
    assert export_grids(pads.dataset(result.path, format="parquet")).num_rows == grids.num_rows
    assert gribtoarrow.export_grids is export_grids and "export_grids" in gribtoarrow.__all__


def test_export_grids_merges_the_files_of_a_directory(tmp_path):
    result = export(GribReader(str(MULTI)), tmp_path, "partitioned")
    grids = export_grids(result.path)
    expected = TableReader(result.path).table_metadata()
    assert grids.num_rows == len(expected.grids)
    # the same coordinates on two earth shapes: the files disagree about the radius, so it is null
    assert grids["radius_km"].null_count == grids.num_rows
    assert set(grids["Ni"].to_pylist()) != {None}


def test_export_grids_of_a_table_and_of_nothing(tmp_path):
    assert export_grids(GribReader(str(LAMBERT)).to_table()).num_rows == 0
    assert export_grids(GribReader(str(LAMBERT)).to_table()).column_names == [
        n for n in GRID_TABLE_COLUMNS if n != "grid_id"
    ]
    result = export(GribReader(str(LAMBERT)), tmp_path, "single_file")
    tagged = pq.read_table(result.path).replace_schema_metadata(footer(result.path))
    assert export_grids(tagged).num_rows > 0


def test_the_grid_table_opens_what_the_export_wrote(tmp_path):
    result = GribReader(str(LAMBERT)).to_parquet(str(tmp_path / "out"), layout="normalized")
    spec = shape_for(GribReader(str(LAMBERT)).to_table())
    expected = GribReader(str(LAMBERT)).with_shapes(spec, cells="fraction").to_table()
    for grids in (Path(result.path) / "grids", str(Path(result.path) / "grids" / "grids.parquet"), export_grids(result.path)):
        got = open_table(result.path, grids=grids).with_shapes(spec, cells="fraction").to_table()
        same(canon(expected), canon(got), skip=("modelNo", "forecast_date"))
    # through open(), which forwards the keyword arguments of a table
    got = gribtoarrow.open(result.path, grids=export_grids(result.path)).with_shapes(spec, cells="fraction").to_table()
    same(canon(expected), canon(got), skip=("modelNo", "forecast_date"))


def test_an_export_without_grids_still_works(tmp_path):
    """An export of the version before this one: grid/ and values/ only (and, here, no footer metadata either)."""
    import shutil

    result = GribReader(str(LAMBERT)).to_parquet(str(tmp_path / "out"), layout="normalized")
    shutil.rmtree(Path(result.path) / "grids")
    spec = shape_for(GribReader(str(LAMBERT)).to_table())
    expected = GribReader(str(LAMBERT)).with_shapes(spec, cells="touched").to_table()
    got = TableReader(result.path).with_shapes(spec, cells="touched").to_table()
    same(canon(expected), canon(got), skip=("modelNo", "forecast_date"))
    assert export_grids(result.path).num_rows == 2


# ---------------------------------------------------------------------------------------------------------------------
# 4. the normalized layout from two sources
# ---------------------------------------------------------------------------------------------------------------------

SOURCES = [LAMBERT, REGULAR, ECMWF]


def results(make, table):
    """What readers give: locations (every option) and shapes (every cells), with the same locations and shapes;
    ``make()`` is a new reader."""
    locations = locations_for(table, n=150)
    spec = shape_for(table)
    out = []
    for options in ({}, {"nearest": "valid"}, {"neighbours": 3}, {"interpolate": "idw", "neighbours": 3}):
        out.append(canon(make().with_locations(locations, **options).to_table()))
    for cells in ("centre", "touched", "fraction"):
        out.append(canon(make().with_shapes(spec, cells=cells).to_table()))
    return out


@pytest.mark.parametrize("source", SOURCES, ids=lambda p: p.stem)
def test_two_parts_equal_the_directory(tmp_path, source):
    # the run and the member as columns: a query result has no footers to say them
    result = GribReader(str(source)).to_parquet(str(tmp_path / "out"), layout="normalized", identity_columns=True)
    table = GribReader(str(source)).to_table()
    values, grid, grids = parts(result.path)
    wanted = results(lambda: open_table(result.path), table)
    # (rows sorted: the order of the files, so of the fields, differs between operating systems)
    assert canon(open_table(values=values, grid=grid, grids=grids).to_table()).equals(canon(open_table(result.path).to_table()))
    for a, b in zip(wanted, results(lambda: open_table(values=values, grid=grid, grids=grids), table)):
        assert a.equals(b)
    # without grids= a regular grid gives the same shapes (not the distances: its radius is in the footers); any other
    # has no structure beyond the centre of its cells
    if source == LAMBERT:
        with pytest.raises(ValueError, match="no grid structure"):
            open_table(values=values, grid=grid).with_shapes(shape_for(table), cells="touched")
    else:
        for a, b in list(zip(wanted, results(lambda: open_table(values=values, grid=grid), table)))[4:]:
            assert a.equals(b)


def test_two_parts_of_paths_and_datasets(tmp_path):
    result = GribReader(str(LAMBERT)).to_parquet(str(tmp_path / "out"), layout="normalized", identity_columns=True)
    path = Path(result.path)
    spec = shape_for(GribReader(str(LAMBERT)).to_table())
    expected = canon(open_table(result.path).with_shapes(spec, cells="touched").to_table())
    for values, grid, grids in (
        (path / "values", path / "grid", path / "grids"),
        (str(path / "values"), str(path / "grid"), str(path / "grids")),
        (
            pads.dataset(path / "values", format="parquet"),
            pads.dataset(path / "grid", format="parquet"),
            pads.dataset(path / "grids", format="parquet"),
        ),
        (
            pq.read_table(path / "values").to_reader(),
            pq.read_table(path / "grid"),
            pq.read_table(path / "grids").to_batches()[0],
        ),
    ):
        reader = open_table(values=values, grid=grid, grids=grids)
        assert canon(reader.with_shapes(spec, cells="touched").to_table()).equals(expected)


def test_two_parts_read_only_the_columns_they_need(tmp_path):
    result = GribReader(str(LAMBERT)).to_parquet(str(tmp_path / "out"), layout="normalized", identity_columns=True)
    path = Path(result.path)
    reader = open_table(values=pads.dataset(path / "values", format="parquet"), grid=pads.dataset(path / "grid", format="parquet"))
    reader.where(variable=GribReader(str(LAMBERT)).to_table()["shortName"][0].as_py()).to_table()
    assert reader.columns_read is not None
    assert not {"Latitudes", "Longitudes"} & set(reader.columns_read)


@pytest.mark.parametrize("source", [LAMBERT, REGULAR], ids=lambda p: p.stem)
def test_shuffled_rows_give_the_same_results(tmp_path, source):
    """A query without ORDER BY: the rows of both tables in any order."""
    result = GribReader(str(source)).to_parquet(str(tmp_path / "out"), layout="normalized", identity_columns=True)
    table = GribReader(str(source)).to_table()
    values, grid, grids = parts(result.path)
    rng = random.Random(11)

    def shuffled(t):
        order = list(range(t.num_rows))
        rng.shuffle(order)
        return t.take(pa.array(order, pa.int64()))

    shuffled_values, shuffled_grid = shuffled(values), shuffled(grid)

    def two():
        return open_table(values=shuffled_values, grid=shuffled_grid, grids=grids)

    for a, b in zip(results(lambda: open_table(result.path), table), results(lambda: two(), table)):
        assert a.equals(b)


def test_two_parts_with_an_incomplete_or_wrong_input(tmp_path):
    result = GribReader(str(LAMBERT)).to_parquet(str(tmp_path / "out"), layout="normalized")
    values, grid, grids = parts(result.path)
    with pytest.raises(ValueError, match="either source or values"):
        open_table(str(result.path), values=values, grid=grid)
    with pytest.raises(ValueError, match="go together"):
        open_table(values=values)
    with pytest.raises(ValueError, match="go together"):
        open_table(grid=grid)
    with pytest.raises(TypeError, match="needs a source"):
        open_table()
    with pytest.raises(ValueError, match="grid_id"):
        open_table(values=values, grid=without(grid, "grid_id"))
    with pytest.raises(ValueError, match="variables="):
        open_table(values=values, grid=grid, variables={"x": "y"})
    # the grid table of another file: the values refer to grids it does not have
    other = open_table(values=values, grid=grid.slice(0, 10))
    with pytest.raises(ValueError, match="grid/"):
        other.to_table()


# ---------------------------------------------------------------------------------------------------------------------
# DuckDB and polars
# ---------------------------------------------------------------------------------------------------------------------


def test_duckdb_relations_as_grids_values_and_grid(tmp_path):
    duckdb = pytest.importorskip("duckdb")
    result = GribReader(str(LAMBERT)).to_parquet(str(tmp_path / "out"), layout="normalized", identity_columns=True)
    path = Path(result.path)
    full = GribReader(str(LAMBERT)).to_table()
    spec = shape_for(full)
    locations = locations_for(full, n=100)
    con = duckdb.connect()
    wanted = full["shortName"][0].as_py()
    values = con.sql(f"select * from read_parquet('{path}/values/**/*.parquet') where shortName = '{wanted}'")
    grid = con.sql(f"select * from read_parquet('{path}/grid/*.parquet')")
    grids = con.sql(f"select * from read_parquet('{path}/grids/*.parquet')")
    expected_reader = GribReader(str(LAMBERT)).where(shortName=wanted)
    for cells in ("touched", "fraction"):
        expected = expected_reader.with_shapes(spec, cells=cells).to_table()
        got = open_table(values=values, grid=grid, grids=grids).with_shapes(spec, cells=cells).to_table()
        assert expected.num_rows > 0
        same(canon(expected), canon(got), skip=("message_id",))
    want = GribReader(str(LAMBERT)).where(shortName=wanted).with_locations(locations).to_table()
    got = open_table(values=values, grid=grid, grids=grids).with_locations(locations).to_table()
    same(canon(want), canon(got), skip=("message_id",))
    # a long table through DuckDB, with the grid table of its export
    (tmp_path / "long").mkdir()
    long = export(GribReader(str(LAMBERT)), tmp_path / "long", "long")
    query = con.sql(f"select * from read_parquet('{long.path}/*.parquet') where shortName = '{wanted}'")
    grids_long = export_grids(long.path)
    expected = expected_reader.with_shapes(spec, cells="touched").to_table()
    got = TableReader(query, grids=grids_long).with_shapes(spec, cells="touched").to_table()
    same(canon(expected), canon(got), skip=("message_id", *IDENTITY))
    # the grid table of a long export in the database, as a relation
    con.register("grids_long", grids_long)
    got = TableReader(
        con.sql(f"select * from read_parquet('{long.path}/*.parquet') where shortName = '{wanted}'"),
        grids=con.sql("select * from grids_long"),
    ).with_shapes(spec, cells="touched").to_table()
    same(canon(expected), canon(got), skip=("message_id", *IDENTITY))
    # the metadata is readable in SQL (README)
    rows = con.sql(f"select count(*) from parquet_kv_metadata('{long.path}/*.parquet')").fetchall()
    assert rows[0][0] > 0


def test_polars_frames_as_grids_values_and_grid(tmp_path):
    pl = pytest.importorskip("polars")
    result = GribReader(str(LAMBERT)).to_parquet(str(tmp_path / "out"), layout="normalized", identity_columns=True)
    path = Path(result.path)
    full = GribReader(str(LAMBERT)).to_table()
    spec = shape_for(full)
    values = pl.read_parquet(str(path / "values" / "*.parquet"))
    grid = pl.read_parquet(str(path / "grid" / "*.parquet"))
    grids = pl.read_parquet(str(path / "grids" / "*.parquet"))
    for cells in ("touched", "fraction"):
        expected = GribReader(str(LAMBERT)).with_shapes(spec, cells=cells).to_table()
        got = open_table(values=values, grid=grid, grids=grids).with_shapes(spec, cells=cells).to_table()
        same(canon(expected), canon(got), skip=("message_id",))
    # a long table, and the grid table of its export
    (tmp_path / "long").mkdir()
    long = export(GribReader(str(LAMBERT)), tmp_path / "long", "single_file")
    frame = pl.read_parquet(long.path)
    expected = GribReader(str(LAMBERT)).with_shapes(spec, cells="touched").to_table()
    got = TableReader(frame, grids=pl.from_arrow(export_grids(long.path))).with_shapes(spec, cells="touched").to_table()
    same(canon(expected), canon(got), skip=("message_id", "modelNo", "forecast_date"))
    # the run and the member as columns survive polars (a categorical shortName too)
    frame = frame.with_columns(pl.col("shortName").cast(pl.Categorical))
    assert len(TableReader(frame, grids=export_grids(long.path))) == count(LAMBERT)


def test_the_types_of_the_export_read_back(tmp_path):
    """The identity columns keep their types through Parquet (dictionary index widths as the installed pyarrow reads
    them)."""
    result = GribReader(str(LAMBERT)).to_parquet(str(tmp_path / "out"), identity_columns=True)
    written = GribReader(str(LAMBERT)).to_table(identity_columns=True)
    back = pq.read_table(result.path)
    assert set(back.schema.names) == set(written.schema.names)
    for field in written.schema:
        assert back.schema.field(field.name).type == as_read(field.type)


def test_grids_survive_a_missing_footer(tmp_path):
    """A normalized export read from its parts has no footers (a query result): grids= alone gives the shape."""
    result = GribReader(str(LAMBERT)).to_parquet(str(tmp_path / "out"), layout="normalized")
    values, grid, grids = parts(result.path)
    spec = shape_for(GribReader(str(LAMBERT)).to_table())
    with pytest.raises(ValueError, match="no grid structure"):
        open_table(values=values, grid=grid).with_shapes(spec, cells="touched")
    assert open_table(values=values, grid=grid, grids=grids).with_shapes(spec, cells="touched").to_table().num_rows > 0
    assert open_table(values=values, grid=grid, grid_shape=(50, 60)).with_shapes(spec, cells="touched").to_table().num_rows > 0
    assert GRIDS_KEY not in (values.schema.metadata or {})
    assert pc.all(pc.is_valid(grids["grid_id"])).as_py()
