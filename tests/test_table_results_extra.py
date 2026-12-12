"""Query results, second pass (issue #43): what a user gets from the query paths that the first tests do not cover.

* messages with the same identifying columns on two grids of one file, with no ``message_id`` (a database query drops
  it), against GribReader;
* a query result and the grid table of a mixed-radius grid (``lambert_mixed_regular.grib``);
* DuckDB relations and polars frames as the inputs of a query, end to end;
* ``identity_columns=True`` with the other options of an export, and ``where(forecast_date=...)`` on a partitioned one;
* the edges of ``grids=``: an empty table, a ``grid_id`` which matches no grid, a shape which does not match the points.
"""

import collections
import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from test_table_metadata import canon, same
from test_table_reader import locations_for, shape_for
from test_table_reader import same as reader_same

from gribtoarrow import GribReader, TableReader, export_grids, open_table

HERE = Path(__file__).resolve().parent
LAMBERT = HERE / "lambert_small.grib2"
MULTI = HERE / "multi_version_multi_grids.grib"
MIXED = HERE / "lambert_mixed_regular.grib"
REGULAR = HERE / "windows_gfs_f009.grib2"
MISSING = HERE / "missing_values.grib"

IDENTITY = ["forecast_date", "modelNo"]
#: the columns of a location result which say what a message is and where it is
LOCATED = ["shortName", "modelNo", "nearestlatitude", "nearestlongitude", "value"]


def stripped(table: pa.Table) -> pa.Table:
    """``table`` as a query result: no schema metadata."""
    return table.replace_schema_metadata(None)


def without(table: pa.Table, *names: str) -> pa.Table:
    return table.drop_columns([n for n in names if n in table.column_names])


def parts(path) -> tuple[pa.Table, pa.Table, pa.Table]:
    """``values/``, ``grid/`` and ``grids/`` of a normalized export, as a query returns them (no metadata)."""
    path = Path(path)
    return (
        stripped(pq.read_table(path / "values")),
        stripped(pq.read_table(path / "grid")),
        stripped(pq.read_table(path / "grids")),
    )


def located_keys(table: pa.Table) -> collections.Counter:
    """The location results as a multiset of what each row says (the field's name, member and the point it found)."""
    return collections.Counter(zip(*(table[c].to_pylist() for c in LOCATED)))


def fields(reader) -> int:
    return sum(1 for _ in reader)


def with_column(table: pa.Table, name: str, values, type_=pa.float64()) -> pa.Table:
    return table.set_column(
        table.column_names.index(name), name, pa.array([values] * table.num_rows, type_)
    )


# ---------------------------------------------------------------------------------------------------------------------
# 1. the same identifying columns on two grids of one file, without message_id
# ---------------------------------------------------------------------------------------------------------------------


def test_without_message_id_the_messages_of_two_grids_are_one_field_each_identity():
    """Documented (docs/table-metadata.md): the fields of a table without message_id are the distinct identities. The
    twelve messages of multi_version_multi_grids.grib have four: 10u and tprate for two members."""
    table = stripped(GribReader(str(MULTI)).to_table(identity_columns=True))
    reader = TableReader(without(table, "message_id"))
    assert fields(reader) == 4
    assert {f.member for f in reader} == {1, 2}
    # the rows are all there: a result without locations holds every message
    assert reader.to_table().num_rows == GribReader(str(MULTI)).to_table().num_rows


def test_the_normalized_layout_keeps_the_two_grids_apart_without_message_id(tmp_path):
    """grid_id is in the normalized table: the fields are per grid, eight for the four identities of two grids."""
    result = GribReader(str(MULTI)).to_parquet(
        str(tmp_path / "out"), layout="normalized", identity_columns=True
    )
    values, grid, grids = parts(result.path)
    reader = open_table(values=without(values, "message_id"), grid=grid, grids=grids)
    assert fields(reader) == 8


@pytest.mark.xfail(
    strict=True,
    reason="without message_id the normalized query's to_table() drops rows: 375432 of GRIB's 563148 for "
    "multi_version_multi_grids.grib (two identical messages of one grid share a field, the second's rows are lost); "
    "the long table without message_id keeps all of them. GribReader warns that these messages repeat an identity",
)
def test_normalized_without_message_id_to_table_keeps_every_row(tmp_path):
    result = GribReader(str(MULTI)).to_parquet(
        str(tmp_path / "out"), layout="normalized", identity_columns=True
    )
    values, grid, grids = parts(result.path)
    reader = open_table(values=without(values, "message_id"), grid=grid, grids=grids)
    assert reader.to_table().num_rows == GribReader(str(MULTI)).to_table().num_rows


@pytest.mark.xfail(
    strict=True,
    reason="without message_id, the messages of one field on two grids (the same identity) share the field's grid and "
    "lose rows: at a location GRIB gives the 10u member 1 values of all four messages, the long table gives none of "
    "the member 1 rows, and 6 rows of member 2 that GRIB does not give (library: _table.py field grouping by identity; "
    "the table docs say 'one field', not 'wrong')",
)
def test_long_table_without_message_id_locations_equal_grib(tmp_path):
    result = GribReader(str(MULTI)).to_parquet(
        str(tmp_path / "long.parquet"), single_file=True, identity_columns=True
    )
    full = GribReader(str(MULTI)).to_table()
    locations = locations_for(full, n=200)
    query = without(stripped(pq.read_table(result.path)), "message_id")
    got = (
        TableReader(query, grids=export_grids(result.path))
        .with_locations(locations)
        .to_table()
    )
    want = GribReader(str(MULTI)).with_locations(locations).to_table()
    assert located_keys(got) == located_keys(want)


@pytest.mark.xfail(
    strict=True,
    reason="without message_id the normalized query loses the second of two identical messages on a grid: the field "
    "gives one row per location where GRIB gives two (428 rows of 642 for multi_version_multi_grids.grib, 200 "
    "locations); library: _table.py field grouping, the grid_id column does not split messages of one grid",
)
def test_normalized_without_message_id_locations_equal_grib(tmp_path):
    result = GribReader(str(MULTI)).to_parquet(
        str(tmp_path / "out"), layout="normalized", identity_columns=True
    )
    full = GribReader(str(MULTI)).to_table()
    locations = locations_for(full, n=200)
    values, grid, grids = parts(result.path)
    reader = open_table(values=without(values, "message_id"), grid=grid, grids=grids)
    got = reader.with_locations(locations).to_table()
    want = GribReader(str(MULTI)).with_locations(locations).to_table()
    assert located_keys(got) == located_keys(want)


def test_with_message_id_the_locations_of_the_query_equal_grib(tmp_path):
    """The control: the same query with message_id (the footers of the file are not needed for the identities)."""
    result = GribReader(str(MULTI)).to_parquet(
        str(tmp_path / "out"), layout="normalized", identity_columns=True
    )
    full = GribReader(str(MULTI)).to_table()
    locations = locations_for(full, n=200)
    values, grid, grids = parts(result.path)
    got = (
        open_table(values=values, grid=grid, grids=grids)
        .with_locations(locations)
        .to_table()
    )
    want = GribReader(str(MULTI)).with_locations(locations).to_table()
    assert located_keys(got) == located_keys(want)


def test_normalized_directory_keeps_each_message_radius_of_a_mixed_grid(tmp_path):
    """The normalized directory has footers: its messages keep their own radii, as the long export's do."""
    result = GribReader(str(MIXED)).to_parquet(
        str(tmp_path / "out"), layout="normalized"
    )
    locations = locations_for(GribReader(str(MIXED)).to_table(), n=60)
    got = open_table(result.path).with_locations(locations).to_table()
    want = GribReader(str(MIXED)).with_locations(locations).to_table()
    assert radii_of(got) == radii_of(want)


@pytest.mark.xfail(
    strict=True,
    reason="a normalized query (values=, grid=, grids= from the export) has no footers: the grid table has no radius "
    "for the regular grid whose messages disagree, so the distances of the 6367.47 km messages are the default's "
    "(a distance differs in 297 rows of 642 for lambert_mixed_regular.grib's regular grids; the locations are equal)",
)
def test_normalized_query_keeps_each_message_radius(tmp_path):
    result = GribReader(str(MIXED)).to_parquet(
        str(tmp_path / "out"), layout="normalized"
    )
    locations = locations_for(GribReader(str(MIXED)).to_table(), n=60)
    values, grid, grids = parts(result.path)
    got = (
        open_table(values=values, grid=grid, grids=grids)
        .with_locations(locations)
        .to_table()
    )
    want = GribReader(str(MIXED)).with_locations(locations).to_table()
    assert radii_of(got) == radii_of(want)


def test_without_message_id_shapes_are_an_error_not_a_wrong_result(tmp_path):
    """Shapes on the query of the long export: without a grid table, and with one. The merged fields have no grid of
    their own, so cells="touched" / "fraction" raise (loudly) even though the grid table gives each grid its shape."""
    result = GribReader(str(MULTI)).to_parquet(
        str(tmp_path / "long.parquet"), single_file=True, identity_columns=True
    )
    query = without(stripped(pq.read_table(result.path)), "message_id")
    spec = shape_for(GribReader(str(MULTI)).to_table())
    with pytest.raises(ValueError, match="no grid structure"):
        TableReader(query).with_shapes(spec, cells="touched").to_table()
    with pytest.raises(ValueError, match="no grid structure"):
        TableReader(query, grids=export_grids(result.path)).with_shapes(
            spec, cells="fraction"
        ).to_table()
    # the centre cells need no structure: the rows are the same as GribReader's, only the fields merge
    centre = TableReader(query).with_shapes(spec, cells="centre").to_table()
    assert (
        centre.num_rows
        == GribReader(str(MULTI)).with_shapes(spec, cells="centre").to_table().num_rows
    )


# ---------------------------------------------------------------------------------------------------------------------
# 2. grids= and a grid whose messages have two earth radii
# ---------------------------------------------------------------------------------------------------------------------


def radii_of(table: pa.Table) -> list[tuple[int, float]]:
    """(message, distance) of every row, sorted: the distances to a tolerance of 1e-6 km (the last digits differ)."""
    rows = sorted(zip(table["message_id"].to_pylist(), table["distance"].to_pylist()))
    return [(m, pytest.approx(d, abs=1e-6)) for m, d in rows]


def test_export_grids_gives_no_radius_for_a_grid_with_two_radii(tmp_path):
    """The regular grids of lambert_mixed_regular.grib have messages on two earth radii: the grid table says nothing
    (null), where the Lambert grid (one radius) says 6371.229."""
    result = GribReader(str(MIXED)).to_parquet(str(tmp_path / "long"), single_file=True)
    grids = export_grids(result.path)
    by_type = {
        t: r
        for t, r in zip(grids["gridType"].to_pylist(), grids["radius_km"].to_pylist())
    }
    assert by_type["lambert"] == 6371.229
    regular = [
        r
        for t, r in zip(grids["gridType"].to_pylist(), grids["radius_km"].to_pylist())
        if t == "regular_ll"
    ]
    assert regular and all(r is None for r in regular)


def test_the_export_keeps_each_message_radius_of_a_mixed_grid(tmp_path):
    """The footers, read by TableReader on the export: each message keeps its own radius (GRIB's distances)."""
    result = GribReader(str(MIXED)).to_parquet(str(tmp_path / "long"), single_file=True)
    locations = locations_for(GribReader(str(MIXED)).to_table(), n=60)
    got = TableReader(result.path).with_locations(locations).to_table()
    want = GribReader(str(MIXED)).with_locations(locations).to_table()
    assert radii_of(got) == radii_of(want)


@pytest.mark.xfail(
    strict=True,
    reason="a query with grids= (from export_grids) has no footers and the grid table has no radius for a regular grid "
    "whose messages disagree, so every message gets 6371.229: the messages on 6367.47 km get the wrong distances "
    "(27 of 69 rows in lambert_mixed_regular.grib, 60 locations); the spec says a query needs grids= for the radius",
)
def test_query_with_grids_keeps_each_message_radius(tmp_path):
    result = GribReader(str(MIXED)).to_parquet(str(tmp_path / "long"), single_file=True)
    locations = locations_for(GribReader(str(MIXED)).to_table(), n=60)
    query = stripped(pq.read_table(result.path))
    got = (
        TableReader(query, grids=export_grids(result.path))
        .with_locations(locations)
        .to_table()
    )
    want = GribReader(str(MIXED)).with_locations(locations).to_table()
    assert radii_of(got) == radii_of(want)


def test_query_with_grids_radius_forced_for_the_grid_is_the_one_the_user_gave(tmp_path):
    """Forcing one radius on the grid table: every message gets it (the grid table wins over the messages' radius on
    the query, as documented)."""
    result = GribReader(str(MIXED)).to_parquet(str(tmp_path / "long"), single_file=True)
    locations = locations_for(GribReader(str(MIXED)).to_table(), n=60)
    grids = export_grids(result.path)
    forced = pa.table(
        {
            "key": grids["key"],
            "radius_km": pa.array([5000.0] * grids.num_rows, pa.float64()),
        }
    )
    query = stripped(pq.read_table(result.path))
    got = TableReader(query, grids=forced).with_locations(locations).to_table()
    base = TableReader(query, grids=grids).with_locations(locations).to_table()
    # the grid table has no radius for this grid, so the base is the default radius for every message: the forced one
    # scales every distance by 5000 / 6371.229
    ratio = [
        a / b
        for a, b in zip(got["distance"].to_pylist(), base["distance"].to_pylist())
        if b
    ]
    assert ratio and all(abs(r - 5000.0 / 6371.229) < 1e-9 for r in ratio)


# ---------------------------------------------------------------------------------------------------------------------
# 3. DuckDB and polars, end to end
# ---------------------------------------------------------------------------------------------------------------------


def duck_parts(duckdb, path, short_name):
    """The values (a WHERE, no ORDER BY), the grid and the grid table as DuckDB relations of a normalized export."""
    con = duckdb.connect()
    values = con.sql(
        f"select * from read_parquet('{path}/values/**/*.parquet') where shortName = '{short_name}'"
    )
    grid = con.sql(f"select * from read_parquet('{path}/grid/*.parquet')")
    grids = con.sql(f"select * from read_parquet('{path}/grids/*.parquet')")
    return con, values, grid, grids


@pytest.mark.parametrize("source", [LAMBERT, REGULAR], ids=lambda p: p.stem)
def test_duckdb_query_gives_grib_locations_and_shapes(tmp_path, source):
    duckdb = pytest.importorskip("duckdb")
    result = GribReader(str(source)).to_parquet(
        str(tmp_path / "out"), layout="normalized", identity_columns=True
    )
    path = Path(result.path).as_posix()
    full = GribReader(str(source)).to_table()
    short_name = full["shortName"][0].as_py()
    con, values, grid, grids = duck_parts(duckdb, path, short_name)
    locations = locations_for(full, n=120)
    spec = shape_for(full)

    def wanted():
        return GribReader(str(source)).where(shortName=short_name)

    for kw in ({"nearest": "valid"}, {"neighbours": 4}):
        want = wanted().with_locations(locations, **kw).to_table()
        got = (
            open_table(values=values, grid=grid, grids=grids)
            .with_locations(locations, **kw)
            .to_table()
        )
        same(canon(want), canon(got), skip=("message_id",))
    # interpolated values: the sum of the weights follows the order of equally distant neighbours (an ulp can change)
    want = (
        wanted().with_locations(locations, neighbours=4, interpolate="idw").to_table()
    )
    got = (
        open_table(values=values, grid=grid, grids=grids)
        .with_locations(locations, neighbours=4, interpolate="idw")
        .to_table()
    )
    reader_same(
        canon(without(want, "message_id")), canon(without(got, "message_id")), idw=True
    )
    for cells in ("touched", "fraction"):
        want = wanted().with_shapes(spec, cells=cells).to_table()
        got = (
            open_table(values=values, grid=grid, grids=grids)
            .with_shapes(spec, cells=cells)
            .to_table()
        )
        assert want.num_rows > 0
        same(canon(want), canon(got), skip=("message_id",))
    con.close()


def test_duckdb_query_results_do_not_depend_on_row_order(tmp_path):
    """The same relations, with the rows of the query in reverse order (ORDER BY point DESC): same results."""
    duckdb = pytest.importorskip("duckdb")
    result = GribReader(str(LAMBERT)).to_parquet(
        str(tmp_path / "out"), layout="normalized", identity_columns=True
    )
    path = Path(result.path).as_posix()
    full = GribReader(str(LAMBERT)).to_table()
    short_name = full["shortName"][0].as_py()
    locations = locations_for(full, n=80)
    con, values, grid, grids = duck_parts(duckdb, path, short_name)
    reverse_grid = con.sql(
        f"select * from read_parquet('{path}/grid/*.parquet') order by point desc"
    )
    reverse_values = con.sql(
        f"select * from read_parquet('{path}/values/**/*.parquet') where shortName = '{short_name}' order by point desc"
    )
    a = (
        open_table(values=values, grid=grid, grids=grids)
        .with_locations(locations, nearest="valid")
        .to_table()
    )
    b = (
        open_table(values=reverse_values, grid=reverse_grid, grids=grids)
        .with_locations(locations, nearest="valid")
        .to_table()
    )
    same(canon(a), canon(b), skip=("message_id",))
    con.close()


def test_duckdb_long_query_with_grids_of_the_export(tmp_path):
    """A long export read through a DuckDB WHERE, with export_grids as a relation (the shape and the radius)."""
    duckdb = pytest.importorskip("duckdb")
    result = GribReader(str(LAMBERT)).to_parquet(
        str(tmp_path / "long.parquet"), single_file=True, identity_columns=True
    )
    full = GribReader(str(LAMBERT)).to_table()
    short_name = full["shortName"][0].as_py()
    locations = locations_for(full, n=100)
    spec = shape_for(full)
    con = duckdb.connect()
    con.register("grid_table", export_grids(result.path))
    query = con.sql(
        f"select * from read_parquet('{Path(result.path).as_posix()}') where shortName = '{short_name}'"
    )
    got = (
        open_table(query, grids=con.sql("select * from grid_table"))
        .with_locations(locations)
        .to_table()
    )
    want = (
        GribReader(str(LAMBERT))
        .where(shortName=short_name)
        .with_locations(locations)
        .to_table()
    )
    same(canon(want), canon(got), skip=("message_id",))
    shapes = (
        open_table(query, grids=con.sql("select * from grid_table"))
        .with_shapes(spec, cells="fraction")
        .to_table()
    )
    want = (
        GribReader(str(LAMBERT))
        .where(shortName=short_name)
        .with_shapes(spec, cells="fraction")
        .to_table()
    )
    same(canon(want), canon(shapes), skip=("message_id",))
    con.close()


def test_polars_frames_with_categorical_and_string_columns(tmp_path):
    pl = pytest.importorskip("polars")
    result = GribReader(str(LAMBERT)).to_parquet(
        str(tmp_path / "out"), layout="normalized", identity_columns=True
    )
    path = Path(result.path)
    full = GribReader(str(LAMBERT)).to_table()
    short_name = full["shortName"][0].as_py()
    locations = locations_for(full, n=100)
    values = pl.read_parquet(str(path / "values" / "*.parquet")).filter(
        pl.col("shortName") == short_name
    )
    values = values.with_columns(
        pl.col("shortName").cast(pl.Categorical),
        pl.col("typeOfLevel").cast(pl.Categorical),
    )
    grid = pl.read_parquet(str(path / "grid" / "*.parquet"))
    grids = pl.read_parquet(str(path / "grids" / "*.parquet")).with_columns(
        pl.col("gridType").cast(pl.Categorical)
    )
    got = (
        open_table(values=values, grid=grid, grids=grids)
        .with_locations(locations, nearest="valid")
        .to_table()
    )
    want = (
        GribReader(str(LAMBERT))
        .where(shortName=short_name)
        .with_locations(locations, nearest="valid")
        .to_table()
    )
    same(canon(want), canon(got), skip=("message_id",))


# ---------------------------------------------------------------------------------------------------------------------
# 4. identity columns with the other export options
# ---------------------------------------------------------------------------------------------------------------------


def test_identity_with_missing_v1_names_and_file_longitudes(tmp_path):
    options = dict(identity_columns=True, missing=-1.0, names="v1", longitudes="file")
    expected = GribReader(str(MISSING)).to_table(**options)
    assert expected.column_names == [
        "message_id",
        "shortName",
        "parameterId",
        "step",
        "startStep",
        "level",
        "typeOfLevel",
        "datetime",
        "forecast_date",
        "modelNo",
        "latitude",
        "longitude",
        "value",
    ]
    assert expected.schema.field("forecast_date").type == pa.timestamp("us")
    assert expected["value"].null_count == 0 and -1.0 in expected["value"].to_pylist()
    result = GribReader(str(MISSING)).to_parquet(
        str(tmp_path / "one.parquet"), single_file=True, **options
    )
    back = pq.read_table(result.path)
    assert back.column_names == expected.column_names
    assert back.schema.field("modelNo").type == pa.uint8()
    reader = TableReader(result.path)
    assert reader.to_table(identity_columns=True).num_rows == expected.num_rows
    # the same fields as the reader of the file, with the missing points as the file's -1.0
    assert fields(reader) == fields(GribReader(str(MISSING)))
    located = reader.with_locations(
        locations_for(expected, n=50), nearest="valid"
    ).to_table()
    want = (
        GribReader(str(MISSING))
        .with_locations(locations_for(expected, n=50), nearest="valid")
        .to_table()
    )
    assert located.num_rows == want.num_rows


def test_single_file_and_the_normalized_layout_are_refused_with_identity(tmp_path):
    """The normalized layout is a directory: asking for it as a single file is an error, with or without the columns."""
    with pytest.raises(ValueError, match="single_file=True cannot be combined"):
        GribReader(str(LAMBERT)).to_parquet(
            str(tmp_path / "norm.parquet"),
            layout="normalized",
            single_file=True,
            identity_columns=True,
        )


def test_partitioned_export_where_forecast_date_with_identity(tmp_path):
    result = GribReader(str(MULTI)).to_parquet(
        str(tmp_path / "out"), partition_by=["forecast_date"], identity_columns=True
    )
    dirs = sorted(p.name for p in Path(result.path).iterdir())
    assert dirs and all(d.startswith("forecast_date=") for d in dirs)
    reader = TableReader(result.path)
    when = datetime.datetime(2024, 3, 15)
    # the fields are the messages (message_id is there): twelve, all of the one run
    assert fields(reader.where(forecast_date=when)) == fields(reader) == 12
    assert (
        fields(
            TableReader(result.path).where(forecast_date=datetime.datetime(2024, 3, 16))
        )
        == 0
    )
    picked = (
        TableReader(result.path)
        .where(forecast_date=when)
        .to_table(identity_columns=True)
    )
    assert set(picked["forecast_date"].to_pylist()) == {when}


def test_normalized_partitioned_by_forecast_date_with_identity(tmp_path):
    """A normalized export partitioned by the run: the values are partitioned, the grid tables are whole, and a
    where(forecast_date=...) gives the fields of that run only."""
    gfs = REGULAR
    result = GribReader(str(gfs)).to_parquet(
        str(tmp_path / "norm"),
        layout="normalized",
        partition_by=["forecast_date"],
        identity_columns=True,
    )
    assert (Path(result.path) / "grids" / "grids.parquet").exists()
    table = TableReader(result.path).to_table(identity_columns=True)
    assert table.num_rows == GribReader(str(gfs)).to_table().num_rows
    when = table["forecast_date"][0].as_py()
    picked = TableReader(result.path).where(forecast_date=when)
    assert fields(picked) >= 1
    assert set(picked.to_table(identity_columns=True)["forecast_date"].to_pylist()) == {
        when
    }


# ---------------------------------------------------------------------------------------------------------------------
# 5. the edges of grids=
# ---------------------------------------------------------------------------------------------------------------------


def test_an_empty_grid_table_is_the_same_as_none_on_a_normalized_query(tmp_path):
    result = GribReader(str(LAMBERT)).to_parquet(
        str(tmp_path / "out"), layout="normalized"
    )
    values, grid, grids = parts(result.path)
    empty = grids.slice(0, 0)
    assert empty.num_rows == 0
    spec = shape_for(GribReader(str(LAMBERT)).to_table())
    locations = locations_for(GribReader(str(LAMBERT)).to_table(), n=40)
    plain = open_table(values=values, grid=grid).with_locations(locations).to_table()
    with_empty = (
        open_table(values=values, grid=grid, grids=empty)
        .with_locations(locations)
        .to_table()
    )
    assert plain.equals(with_empty)
    with pytest.raises(ValueError, match="no grid structure"):
        open_table(values=values, grid=grid, grids=empty).with_shapes(
            spec, cells="touched"
        ).to_table()


def test_a_grid_id_which_matches_no_grid_is_ignored(tmp_path):
    result = GribReader(str(LAMBERT)).to_parquet(
        str(tmp_path / "out"), layout="normalized"
    )
    values, grid, grids = parts(result.path)
    stranger = pa.table(
        {
            "grid_id": pa.array([123456789], pa.int64()),
            "Ni": pa.array([60]),
            "Nj": pa.array([50]),
        }
    )
    spec = shape_for(GribReader(str(LAMBERT)).to_table())
    with pytest.raises(ValueError, match="no grid structure"):
        open_table(values=values, grid=grid, grids=stranger).with_shapes(
            spec, cells="touched"
        ).to_table()
    centre = (
        open_table(values=values, grid=grid, grids=stranger)
        .with_shapes(spec, cells="centre")
        .to_table()
    )
    assert (
        centre.num_rows
        == open_table(values=values, grid=grid, grids=grids)
        .with_shapes(spec, cells="centre")
        .to_table()
        .num_rows
    )


def test_a_shape_which_does_not_match_the_points_is_ignored(tmp_path):
    """Ni * Nj not the number of points of the grid: the entry gives no shape (silently), so cells='touched' is the
    'no grid structure' error, and the centre results are unaffected. The README and the docs do not say this."""
    result = GribReader(str(LAMBERT)).to_parquet(
        str(tmp_path / "long.parquet"), single_file=True
    )
    query = stripped(pq.read_table(result.path))
    grids = export_grids(result.path)
    bad = with_column(grids, "Ni", 61, pa.int64())
    spec = shape_for(GribReader(str(LAMBERT)).to_table())
    with pytest.raises(ValueError, match="no grid structure"):
        TableReader(query, grids=bad).with_shapes(spec, cells="touched").to_table()
    centre = TableReader(query, grids=bad).with_shapes(spec, cells="centre").to_table()
    assert (
        centre.num_rows
        == TableReader(query, grids=grids)
        .with_shapes(spec, cells="centre")
        .to_table()
        .num_rows
    )


@pytest.mark.xfail(
    strict=True,
    reason="grids/ is documented as one row per grid with its grid_id; for multi_version_multi_grids.grib it has four "
    "rows: a key with two grid_ids (the same coordinates on two earth radii) gets a row with no grid_id as well. "
    "Library: _gridmeta.py TableMetadata.add_grids (a merge by key drops grid_id) and grid_table(), which appends the "
    "grids without one",
)
def test_the_normalized_grid_table_has_one_row_per_grid(tmp_path):
    result = GribReader(str(MULTI)).to_parquet(
        str(tmp_path / "out"), layout="normalized"
    )
    grids = pq.read_table(Path(result.path) / "grids")
    assert grids["grid_id"].null_count == 0
    assert grids.num_rows == len(set(grids["grid_id"].to_pylist())) == 3
