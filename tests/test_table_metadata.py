"""Grid and message metadata of a Parquet export, used by ``TableReader`` (issue #43, phase 4).

``to_parquet`` records, in the key-value metadata of every file, ``gribtoarrow:grids`` (the ``Ni`` / ``Nj`` / grid type /
earth radius of each grid, keyed by what ``TableReader`` computes for the grid) and ``gribtoarrow:messages`` (the
``forecast_date`` / ``modelNo`` of each message). ``TableReader`` uses them to give a curvilinear grid its ``(Nj, Ni)``
shape (``cells="touched"`` / ``"fraction"``, the 2-D domain tolerance), each grid its radius and each field its run and
member; ``grid_shape=`` does the shape for a table which has no metadata. The columns of the export do not change.
"""

import datetime
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as pads
import pyarrow.parquet as pq
import pytest
from test_table_reader import box, locations_for, shape_for

from gribtoarrow import GribReader, TableReader, _core, open_table
from gribtoarrow._gridmeta import GRIDS_KEY, MESSAGES_KEY, TableMetadata

HERE = Path(__file__).resolve().parent
LAMBERT = HERE / "lambert_small.grib2"
OTHER = HERE / "other_grids_small.grib2"
NORWAY = HERE / "norway.grb"
MULTI = HERE / "multi_version_multi_grids.grib"
GFS_00Z = HERE / "windows_gfs_f009.grib2"
GFS_06Z = HERE / "windows_gfs_06z_f009.grib2"

LAYOUTS = ["long", "single_file", "partitioned", "normalized"]


def export(source, path, layout, **kwargs):
    """``source`` (a GribReader) written as ``layout`` to ``path``; the result."""
    if layout == "single_file":
        return source.to_parquet(str(path / "all.parquet"), single_file=True, **kwargs)
    if layout == "partitioned":
        return source.to_parquet(str(path / "out"), partition_by=["shortName"], **kwargs)
    if layout == "normalized":
        return source.to_parquet(str(path / "out"), layout="normalized", **kwargs)
    return source.to_parquet(str(path / "out"), **kwargs)


def metadata_of(result) -> TableMetadata:
    return TableMetadata(pq.read_metadata(f).metadata for f in result.files)


def canon(table: pa.Table) -> pa.Table:
    for i, field in enumerate(table.schema):
        if pa.types.is_dictionary(field.type):
            table = table.set_column(i, field.name, table.column(i).cast(field.type.value_type))
    return table.sort_by([(name, "ascending") for name in table.column_names])


def same(a: pa.Table, b: pa.Table, *, skip=()):
    """Two results hold the same: columns, types and values (the last digits of ``distance`` aside)."""
    assert a.schema.names == b.schema.names
    assert a.schema.types == b.schema.types
    assert a.num_rows == b.num_rows
    for name in a.column_names:
        if name in skip:
            continue
        if name == "distance":
            diff = pc.max(pc.abs(pc.subtract(a[name], b[name]))).as_py()
            assert diff is None or diff <= 1e-6
        else:
            assert a[name].equals(b[name]), name


def footer(name):
    """The ``gribtoarrow:`` key-value metadata of a file (``pq.read_table`` does not carry the metadata a writer adds
    when it closes into the schema of the table: it is in the footer)."""
    return {k: v for k, v in pq.read_metadata(name).metadata.items() if k.startswith(b"gribtoarrow:")}


def count(path):
    """The number of messages of a GRIB file."""
    return sum(1 for _ in GribReader(str(path)))


def grib(path, **where):
    reader = GribReader(str(path))
    return reader.where(**where) if where else reader


# ---------------------------------------------------------------------------------------------------------------------
# the entries
# ---------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("layout", LAYOUTS)
def test_entries_hold_the_grib_keys(tmp_path, layout):
    result = export(GribReader(str(LAMBERT)), tmp_path, layout)
    meta = metadata_of(result)
    assert meta.grids
    for info in meta.grids.values():
        assert (info.grid_type, info.ni, info.nj, info.points) == ("lambert", 60, 50, 3000)
        assert info.radius_km == 6371.229
    expected = {m.get_grib_message_id(): (m.reference_time, m.get_perturbation_number()) for m in GribReader(str(LAMBERT))}
    assert {k: (v.forecast_date, v.model_no) for k, v in meta.messages.items()} == expected
    assert (datetime.datetime(2026, 12, 1), 0) in expected.values()
    if layout == "normalized":
        assert set(meta.by_id) == {info.grid_id for info in meta.grids.values()} and len(meta.by_id) == len(meta.grids)
        assert all(isinstance(info.grid_id, int) for info in meta.grids.values())
    else:
        assert not meta.by_id


@pytest.mark.parametrize("layout", ["long", "single_file", "partitioned"])
def test_the_key_is_what_the_reader_computes_from_the_rows(tmp_path, layout):
    result = export(GribReader(str(OTHER)), tmp_path, layout)
    meta = metadata_of(result)
    grids = TableReader(result.path)._all_grids()
    assert {g.grid_id for g in grids} == set(meta.grids)
    assert all(g.info == meta.grids[g.grid_id] for g in grids)


def test_the_normalized_reader_matches_a_grid_by_its_id(tmp_path):
    result = export(GribReader(str(OTHER)), tmp_path, "normalized")
    meta = metadata_of(result)
    reader = TableReader(result.path)
    infos = {g.info for g in reader._all_grids()}
    assert infos == set(meta.by_id.values()) and None not in infos
    assert {i.grid_type for i in infos} == {"polar_stereographic", "reduced_gg", "rotated_ll"}


def test_a_grid_without_ni_has_no_shape(tmp_path):
    """A reduced Gaussian grid: Ni is missing in GRIB, so the entry has no Ni and the reader no 2-D shape."""
    result = export(grib(OTHER, gridType="reduced_gg"), tmp_path, "long")
    (info,) = metadata_of(result).grids.values()
    assert (info.grid_type, info.ni, info.nj, info.points) == ("reduced_gg", None, 64, 6114)
    (grid,) = TableReader(result.path)._all_grids()
    assert grid.shape == (6114,) and grid.axes is None
    expected = grib(OTHER, gridType="reduced_gg").with_shapes(shape_for(GribReader(str(OTHER)).to_table())).to_table()
    reader = TableReader(result.path).with_shapes(shape_for(GribReader(str(OTHER)).to_table()))
    same(expected, reader.to_table(), skip=("modelNo", "forecast_date"))
    with pytest.raises(ValueError, match="no grid structure"):
        TableReader(result.path).with_shapes(shape_for(GribReader(str(OTHER)).to_table()), cells="touched")


@pytest.mark.parametrize("layout", LAYOUTS)
def test_every_file_has_its_own_entries(tmp_path, layout):
    """Each file lists the grids and messages it holds, whatever the layout."""
    result = export(GribReader(str(LAMBERT)), tmp_path, layout)
    for name in result.files:
        md = pq.read_metadata(name).metadata
        grids = json.loads(md[GRIDS_KEY])
        assert grids and all(set(g) >= {"key", "gridType", "Ni", "Nj", "points", "radius_km"} for g in grids)
        if "/grid/" in name.replace("\\", "/"):
            assert len(grids) == 1 and "grid_id" in grids[0] and MESSAGES_KEY not in md
        else:
            messages = json.loads(md[MESSAGES_KEY])
            assert messages and all(set(v) == {"forecast_date", "modelNo", "radius_km"} for v in messages.values())
    if layout == "partitioned":
        assert all(len(json.loads(pq.read_metadata(f).metadata[MESSAGES_KEY])) == 1 for f in result.files)


def test_columns_are_unchanged(tmp_path):
    """The metadata is not a column: the schema and the data of the files are what ``to_table`` gives."""
    expected = GribReader(str(LAMBERT)).to_table()
    result = export(GribReader(str(LAMBERT)), tmp_path, "long")
    got = pq.read_table(result.path)
    assert canon(got.replace_schema_metadata(None)).equals(canon(expected))
    assert "forecast_date" not in got.column_names and "modelNo" not in got.column_names


def test_a_message_id_is_needed_for_messages_and_locations_have_none(tmp_path):
    table = GribReader(str(LAMBERT)).to_table()
    locations = locations_for(table, n=30)
    result = GribReader(str(LAMBERT)).with_locations(locations).to_parquet(str(tmp_path / "located"))
    assert not metadata_of(result)  # the rows are locations, not the grid
    result = GribReader(str(LAMBERT)).to_parquet(str(tmp_path / "h3"), h3_resolution=3, h3_method="conservative")
    assert not metadata_of(result)


@pytest.mark.parametrize("names", ["legacy", "v1"])
@pytest.mark.parametrize("longitudes", ["normalised", "file", "both"])
def test_the_key_follows_the_names_and_longitudes_of_the_export(tmp_path, names, longitudes):
    result = export(GribReader(str(LAMBERT)), tmp_path, "long", names=names, longitudes=longitudes)
    grids = TableReader(result.path)._all_grids()
    assert grids and all(g.info is not None for g in grids)


# ---------------------------------------------------------------------------------------------------------------------
# shapes and locations on a curvilinear grid
# ---------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("layout", LAYOUTS)
@pytest.mark.parametrize("cells", ["centre", "touched", "fraction"])
def test_lambert_shapes_equal_grib(tmp_path, layout, cells):
    spec = shape_for(GribReader(str(LAMBERT)).to_table())
    result = export(GribReader(str(LAMBERT)), tmp_path, layout)
    expected = GribReader(str(LAMBERT)).with_shapes(spec, cells=cells).to_table()
    assert expected.num_rows > 0
    got = TableReader(result.path).with_shapes(spec, cells=cells).to_table()
    same(canon(expected), canon(got), skip=("modelNo", "forecast_date"))


@pytest.mark.parametrize("layout", LAYOUTS)
@pytest.mark.parametrize("grid_type", ["polar_stereographic", "rotated_ll"])
@pytest.mark.parametrize("cells", ["touched", "fraction"])
def test_other_curvilinear_shapes_equal_grib(tmp_path, layout, grid_type, cells):
    table = grib(OTHER, gridType=grid_type).to_table()
    spec = shape_for(table)
    result = export(grib(OTHER, gridType=grid_type), tmp_path, layout)
    expected = grib(OTHER, gridType=grid_type).with_shapes(spec, cells=cells).to_table()
    assert expected.num_rows > 0
    got = TableReader(result.path).with_shapes(spec, cells=cells).to_table()
    same(canon(expected), canon(got), skip=("modelNo", "forecast_date"))


def test_a_shape_across_the_edge_of_the_domain(tmp_path):
    table = GribReader(str(LAMBERT)).to_table()
    lat, lon = table["Latitudes"], table["Longitudes"]
    # a box which sticks out of the domain on every side
    spec = {"wide": box(pc.min(lon).as_py() - 2, pc.min(lat).as_py() - 2, pc.max(lon).as_py() + 2, pc.max(lat).as_py() + 2)}
    result = export(GribReader(str(LAMBERT)), tmp_path, "long")
    for cells in ("centre", "touched", "fraction"):
        expected = GribReader(str(LAMBERT)).with_shapes(spec, cells=cells).to_table()
        got = TableReader(result.path).with_shapes(spec, cells=cells).to_table()
        same(canon(expected), canon(got), skip=("modelNo", "forecast_date"))


@pytest.mark.parametrize("layout", LAYOUTS)
@pytest.mark.parametrize("options", [{}, {"nearest": "valid"}, {"neighbours": 4}])
def test_lambert_locations_near_the_edge_equal_grib(tmp_path, layout, options):
    table = GribReader(str(LAMBERT)).to_table()
    locations = locations_for(table, n=300)
    result = export(GribReader(str(LAMBERT)), tmp_path, layout)
    expected = GribReader(str(LAMBERT)).with_locations(locations, **options).to_table()
    got = TableReader(result.path).with_locations(locations, **options).to_table()
    assert 0 < expected.num_rows
    same(canon(expected), canon(got))
    # what the table alone decides differently: without the shape the domain tolerance is the unstructured one
    before = TableReader(table).with_locations(locations, **options).to_table()
    assert before.num_rows > expected.num_rows


@pytest.mark.parametrize("grid_type", ["polar_stereographic", "rotated_ll"])
def test_other_curvilinear_locations_are_closer_to_grib_with_the_shape(tmp_path, grid_type):
    """GRIB's tolerance for these grids is not the 2-D estimate (it is eccodes' own spacing), so the edge can differ by
    a point; the shape never loses a point GRIB keeps and keeps no more than the unstructured rule does."""
    table = grib(OTHER, gridType=grid_type).to_table()
    locations = locations_for(table, n=400, seed=5)
    result = export(grib(OTHER, gridType=grid_type), tmp_path, "long")
    expected = grib(OTHER, gridType=grid_type).with_locations(locations).to_table()
    with_shape = TableReader(result.path).with_locations(locations).to_table()
    without = TableReader(table).with_locations(locations).to_table()
    rows = lambda t: set(t["name"].to_pylist())  # noqa: E731
    assert rows(expected) <= rows(with_shape) <= rows(without)
    assert with_shape.num_rows < without.num_rows


# ---------------------------------------------------------------------------------------------------------------------
# regular grids
# ---------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("layout", LAYOUTS)
def test_regular_grids_keep_their_inferred_axes(tmp_path, layout):
    result = export(GribReader(str(NORWAY)), tmp_path, layout)
    reader = TableReader(result.path)
    grids = reader._all_grids()
    assert grids and all(g.axes is not None and len(g.shape) == 2 for g in grids)
    for g in grids:
        assert g.info is not None and g.shape == (g.info.nj, g.info.ni)
    spec = shape_for(GribReader(str(NORWAY)).to_table())
    for cells in ("centre", "touched", "fraction"):
        expected = GribReader(str(NORWAY)).with_shapes(spec, cells=cells).to_table()
        same(canon(expected), canon(TableReader(result.path).with_shapes(spec, cells=cells).to_table()), skip=("modelNo", "forecast_date"))


def test_metadata_never_overrides_inferred_axes():
    table = GribReader(str(NORWAY)).to_table()
    reader = TableReader(table)
    grid = reader._all_grids()[0]
    wrong = {
        "key": grid.grid_id,
        "gridType": "regular_ll",
        "Ni": grid.shape[0],  # Ni and Nj swapped
        "Nj": grid.shape[1],
        "points": grid.size,
        "radius_km": None,
    }
    tagged = table.replace_schema_metadata({GRIDS_KEY: json.dumps([wrong]).encode()})
    other = TableReader(tagged)
    again = [g for g in other._all_grids() if g.grid_id == grid.grid_id][0]
    assert again.info is not None and again.shape == grid.shape and again.axes is not None


# ---------------------------------------------------------------------------------------------------------------------
# the radius
# ---------------------------------------------------------------------------------------------------------------------


def test_the_entry_is_the_radius_grib_uses(tmp_path):
    table = GribReader(str(NORWAY)).to_table()
    locations = locations_for(table, n=100)
    result = export(GribReader(str(NORWAY)), tmp_path, "long")
    assert {info.radius_km for info in metadata_of(result).grids.values()} == {6367.47}
    expected = GribReader(str(NORWAY)).with_locations(locations).to_table()
    got = TableReader(result.path).with_locations(locations).to_table()
    same(canon(expected), canon(got), skip=("modelNo", "forecast_date"))
    assert pc.max(got["distance"]).as_py() > 0
    # an in-memory table (no metadata) uses 6371.229, and its distances are longer by the ratio of the radii
    plain = TableReader(table).with_locations(locations).to_table()
    assert plain.num_rows == got.num_rows
    assert canon(plain)["distance"].equals(canon(plain)["distance"]) and not canon(plain)["distance"].equals(canon(got)["distance"])
    ratio = pc.sum(plain["distance"]).as_py() / pc.sum(got["distance"]).as_py()
    assert ratio == pytest.approx(6371.229 / 6367.47, rel=1e-6)


def test_the_radius_argument_wins_over_the_metadata(tmp_path):
    table = GribReader(str(NORWAY)).to_table()
    locations = locations_for(table, n=100)
    result = export(GribReader(str(NORWAY)), tmp_path, "long")
    default = TableReader(table).with_locations(locations).to_table()
    given = TableReader(result.path, radius=6371.229).with_locations(locations).to_table()
    same(canon(default), canon(given), skip=("modelNo", "forecast_date"))
    other = TableReader(result.path, radius=6000.0).with_locations(locations).to_table()
    ratio = pc.sum(other["distance"]).as_py() / pc.sum(given["distance"]).as_py()
    assert ratio == pytest.approx(6000.0 / 6371.229, rel=1e-6)


def test_hand_made_metadata_with_another_radius():
    table = GribReader(str(NORWAY)).to_table()
    locations = locations_for(table, n=100)
    base = TableReader(table).with_locations(locations).to_table()
    entries = [
        {"key": g.grid_id, "gridType": "x", "Ni": None, "Nj": None, "points": g.size, "radius_km": 6000.0}
        for g in TableReader(table)._all_grids()
    ]
    tagged = table.replace_schema_metadata({GRIDS_KEY: json.dumps(entries).encode()})
    got = TableReader(tagged).with_locations(locations).to_table()
    ratio = pc.sum(got["distance"]).as_py() / pc.sum(base["distance"]).as_py()
    assert ratio == pytest.approx(6000.0 / 6371.229, rel=1e-6)
    assert TableReader(tagged, radius=6371.229).with_locations(locations).to_table()["distance"].equals(base["distance"])


@pytest.mark.parametrize("bad", [0, -5, "x", float("nan"), True])
def test_an_unusable_radius_in_the_metadata_is_ignored(bad):
    table = GribReader(str(NORWAY)).to_table()
    locations = locations_for(table, n=50)
    base = TableReader(table).with_locations(locations).to_table()
    entries = [
        {"key": g.grid_id, "gridType": "x", "Ni": None, "Nj": None, "points": g.size, "radius_km": bad}
        for g in TableReader(table)._all_grids()
    ]
    raw = json.dumps(entries).encode().replace(b"NaN", b'"NaN"')
    tagged = table.replace_schema_metadata({GRIDS_KEY: raw})
    assert TableReader(tagged).with_locations(locations).to_table()["distance"].equals(base["distance"])


def test_radius_of_the_fields_of_two_earths(tmp_path):
    """The two fields of a file on the same coordinates but another earth shape are a conflict: neither radius is used."""
    result = export(GribReader(str(HERE / "lambert_mixed_regular.grib")), tmp_path, "long")
    meta = metadata_of(result)
    radii = {info.radius_km for info in TableMetadata(pq.read_metadata(f).metadata for f in result.files).grids.values()}
    reader = TableReader(result.path)
    for grid in reader._all_grids():
        if grid.info is None:
            assert grid.grid_id not in meta.grids
        else:
            assert grid.info.radius_km in radii


# ---------------------------------------------------------------------------------------------------------------------
# grid_shape=
# ---------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("cells", ["touched", "fraction"])
def test_grid_shape_of_a_table_without_metadata(cells):
    table = GribReader(str(LAMBERT)).to_table()
    assert not table.schema.metadata
    spec = shape_for(table)
    expected = GribReader(str(LAMBERT)).with_shapes(spec, cells=cells).to_table()
    with pytest.raises(ValueError, match="grid_shape"):
        TableReader(table).with_shapes(spec, cells=cells)
    got = TableReader(table, grid_shape=(50, 60)).with_shapes(spec, cells=cells).to_table()
    same(expected, got, skip=("modelNo", "forecast_date"))
    got = open_table(table, grid_shape=[50, 60]).with_shapes(spec, cells=cells).to_table()
    same(expected, got, skip=("modelNo", "forecast_date"))


def test_grid_shape_gives_the_locations_the_2d_tolerance():
    table = GribReader(str(LAMBERT)).to_table()
    locations = locations_for(table, n=300)
    expected = GribReader(str(LAMBERT)).with_locations(locations).to_table()
    got = TableReader(table, grid_shape=(50, 60)).with_locations(locations).to_table()
    same(expected, got, skip=("modelNo", "forecast_date"))
    assert TableReader(table).with_locations(locations).to_table().num_rows > expected.num_rows


def test_grid_shape_applies_only_to_grids_of_that_size_without_axes():
    table = GribReader(str(HERE / "lambert_mixed_regular.grib")).to_table()
    reader = TableReader(table, grid_shape=(50, 60))
    shapes = {g.size: (g.shape, g.axes is not None) for g in reader._all_grids()}
    assert shapes[3000] == ((50, 60), False)
    assert all(axes for size, (_, axes) in shapes.items() if size != 3000)  # the regular grids keep their axes
    other = TableReader(table, grid_shape=(10, 10))  # no grid has 100 points
    assert all(g.shape != (10, 10) for g in other._all_grids())
    with pytest.raises(ValueError, match="no grid structure"):
        other.with_shapes(shape_for(table), cells="touched")


def test_grid_shape_wins_over_the_metadata(tmp_path):
    result = export(GribReader(str(LAMBERT)), tmp_path, "long")
    assert {g.shape for g in TableReader(result.path)._all_grids()} == {(50, 60)}
    assert {g.shape for g in TableReader(result.path, grid_shape=(60, 50))._all_grids()} == {(60, 50)}


@pytest.mark.parametrize(
    "bad",
    [(0, 5), (5, 0), (-1, 5), (5,), (1, 2, 3), "ab", (1.5, 2), (True, 2), (None, 2), 7, (2.0, 3.0), []],
)
def test_bad_grid_shapes_raise(bad):
    table = GribReader(str(LAMBERT)).to_table()
    with pytest.raises(ValueError, match="grid_shape"):
        TableReader(table, grid_shape=bad)


def test_grid_shape_accepts_any_integers():
    table = GribReader(str(LAMBERT)).to_table()
    assert TableReader(table, grid_shape=(50, 60))._grid_shape == (50, 60)
    assert TableReader(table, grid_shape=pa.array([50, 60]).to_pylist())._grid_shape == (50, 60)
    assert TableReader(table, grid_shape=None)._grid_shape is None


# ---------------------------------------------------------------------------------------------------------------------
# runs and members
# ---------------------------------------------------------------------------------------------------------------------


def located(reader, table):
    return reader.with_locations(locations_for(table, n=50)).to_table()


@pytest.mark.parametrize("layout", LAYOUTS)
def test_members_are_separate_fields_with_their_number(tmp_path, layout):
    table = GribReader(str(MULTI)).to_table()
    result = export(GribReader(str(MULTI)), tmp_path, layout)
    reader = TableReader(result.path)
    assert len(reader) == count(MULTI)
    assert sorted((f.member, f.reference_time) for f in reader) == sorted(
        (m.get_perturbation_number(), m.reference_time) for m in GribReader(str(MULTI))
    )
    expected = located(GribReader(str(MULTI)), table)
    got = located(TableReader(result.path), table)
    assert set(got["modelNo"].to_pylist()) == {1, 2}
    assert got["forecast_date"].to_pylist()[0] == datetime.datetime(2024, 3, 15)
    # (not the distances: the grids of this file are on the same coordinates on two earth shapes, 6367.47 and 6371.229
    # km, which the coordinates can not tell apart: the entries disagree, so none is used)
    same(canon(expected), canon(got), skip=("distance",))


def test_without_the_metadata_the_member_is_null():
    table = GribReader(str(MULTI)).to_table()
    got = located(TableReader(table), table)
    assert set(got["modelNo"].to_pylist()) == {None}
    assert set(got["forecast_date"].to_pylist()) == {datetime.datetime(2024, 3, 15, 3)}  # the valid time


def test_two_runs_in_one_file(tmp_path):
    both = tmp_path / "both.grib2"
    both.write_bytes(GFS_00Z.read_bytes() + GFS_06Z.read_bytes())
    table = GribReader(str(both)).to_table()
    result = export(GribReader(str(both)), tmp_path, "long")
    reader = TableReader(result.path)
    assert len(reader) == count(both)
    assert {f.reference_time for f in reader} == {datetime.datetime(2026, 1, 1, 0), datetime.datetime(2026, 1, 1, 6)}
    expected = located(GribReader(str(both)), table)
    got = located(TableReader(result.path), table)
    assert len(set(got["forecast_date"].to_pylist())) == 2
    same(canon(expected), canon(got))


def test_columns_of_the_table_win_over_the_metadata(tmp_path):
    result = export(GribReader(str(MULTI)), tmp_path, "single_file")
    table = pq.read_table(result.path).replace_schema_metadata(footer(result.path))
    assert MESSAGES_KEY in table.schema.metadata
    n = table.num_rows
    tagged = table.append_column("forecast_date", pa.array([datetime.datetime(2000, 1, 1)] * n, pa.timestamp("us")))
    tagged = tagged.append_column("modelNo", pa.array([9] * n, pa.uint8()))
    got = located(TableReader(tagged), GribReader(str(MULTI)).to_table())
    assert set(got["modelNo"].to_pylist()) == {9}
    assert set(got["forecast_date"].to_pylist()) == {datetime.datetime(2000, 1, 1)}


# ---------------------------------------------------------------------------------------------------------------------
# readers of the files which are not TableReader, and what a TableReader writes
# ---------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("layout", ["long", "partitioned", "normalized"])
def test_other_readers_still_read_every_export(tmp_path, layout):
    expected = GribReader(str(MULTI)).to_table()
    result = export(GribReader(str(MULTI)), tmp_path, layout, max_rows_per_file=30000)
    assert len(result.files) > 2
    if layout == "normalized":
        values = pq.read_table(str(Path(result.path) / "values"))
        assert values.num_rows == expected.num_rows
        assert pads.dataset(str(Path(result.path) / "values"), format="parquet").count_rows() == expected.num_rows
        return
    assert pq.read_table(result.path).num_rows == expected.num_rows
    assert pads.dataset(result.path, format="parquet", partitioning="hive").count_rows() == expected.num_rows
    polars = pytest.importorskip("polars")
    assert polars.read_parquet(sorted(result.files)).height == expected.num_rows
    assert polars.scan_parquet(sorted(result.files)).collect().height == expected.num_rows


def test_a_directory_of_files_with_different_metadata(tmp_path):
    result = export(GribReader(str(MULTI)), tmp_path, "long", max_rows_per_file=1)
    assert len(result.files) > 3
    metas = {pq.read_metadata(f).metadata[MESSAGES_KEY] for f in result.files}
    assert len(metas) > 1  # the files differ in their metadata only
    assert len({pq.read_schema(f).remove_metadata() for f in result.files}) == 1
    table = pq.read_table(result.path)
    assert table.num_rows == GribReader(str(MULTI)).to_table().num_rows
    assert len(TableReader(result.path)) == count(MULTI)


def test_a_table_read_back_from_the_export_keeps_the_metadata(tmp_path):
    """A table with the metadata of the footer, a dataset and a path are read alike (``pq.read_table`` itself does not
    put the key-value metadata of a footer into the schema of its table: open the path or a dataset)."""
    result = export(GribReader(str(LAMBERT)), tmp_path, "single_file")
    table = pq.read_table(result.path).replace_schema_metadata(footer(result.path))
    spec = shape_for(GribReader(str(LAMBERT)).to_table())
    expected = GribReader(str(LAMBERT)).with_shapes(spec, cells="touched").to_table()
    got = TableReader(table).with_shapes(spec, cells="touched").to_table()
    same(canon(expected), canon(got), skip=("modelNo", "forecast_date"))
    got = TableReader(pads.dataset(result.path)).with_shapes(spec, cells="touched").to_table()
    same(canon(expected), canon(got), skip=("modelNo", "forecast_date"))


@pytest.mark.parametrize("layout", LAYOUTS)
def test_a_table_reader_passes_the_metadata_on(tmp_path, layout):
    first = export(GribReader(str(LAMBERT)), tmp_path, layout)
    again = TableReader(first.path).to_parquet(str(tmp_path / "again"))
    a, b = metadata_of(first), metadata_of(again)
    assert {k: (v.grid_type, v.ni, v.nj, v.points, v.radius_km) for k, v in a.grids.items() if v.grid_id is None} == {
        k: (v.grid_type, v.ni, v.nj, v.points, v.radius_km) for k, v in b.grids.items()
    } or layout == "normalized"
    assert {k: (v.forecast_date, v.model_no) for k, v in a.messages.items()} == {
        k: (v.forecast_date, v.model_no) for k, v in b.messages.items()
    }
    assert all(v.ni == 60 and v.nj == 50 and v.radius_km == 6371.229 for v in b.grids.values())


def test_without_add_key_value_metadata(tmp_path, monkeypatch):
    """pyarrow 14 has no ``ParquetWriter.add_key_value_metadata``: the footer is then added by copying the file."""
    monkeypatch.delattr(pq.ParquetWriter, "add_key_value_metadata", raising=False)
    spec = shape_for(GribReader(str(LAMBERT)).to_table())
    for layout in ("long", "single_file"):
        sub = tmp_path / layout
        sub.mkdir()
        result = export(GribReader(str(LAMBERT)), sub, layout, max_rows_per_file=4000 if layout == "long" else None)
        meta = metadata_of(result)
        assert len(meta.messages) == 3 and meta.grids
        table = pq.read_table(result.path)
        assert table.num_rows == GribReader(str(LAMBERT)).to_table().num_rows
        expected = GribReader(str(LAMBERT)).with_shapes(spec, cells="fraction").to_table()
        got = TableReader(result.path).with_shapes(spec, cells="fraction").to_table()
        same(canon(expected), canon(got), skip=("modelNo", "forecast_date"))
    assert not list(tmp_path.rglob("*.rewrite"))


# ---------------------------------------------------------------------------------------------------------------------
# an export without metadata, and bad metadata
# ---------------------------------------------------------------------------------------------------------------------


def strip(result, target):
    """The files of ``result`` rewritten without any key-value metadata (an export of the versions before this one)."""
    target.mkdir()
    for name in result.files:
        table = pq.read_table(name).replace_schema_metadata(None)
        pq.write_table(table, str(target / Path(name).name))
    return str(target)


def test_an_export_without_metadata_behaves_as_before(tmp_path):
    result = export(GribReader(str(LAMBERT)), tmp_path, "long")
    old = strip(result, tmp_path / "old")
    reader = TableReader(old)
    assert not reader.table_metadata()
    spec = shape_for(GribReader(str(LAMBERT)).to_table())
    with pytest.raises(ValueError, match="no grid structure"):
        reader.with_shapes(spec, cells="touched")
    locations = locations_for(GribReader(str(LAMBERT)).to_table(), n=200)
    plain = TableReader(GribReader(str(LAMBERT)).to_table()).with_locations(locations).to_table()
    got = TableReader(old).with_locations(locations).to_table()
    assert canon(plain).equals(canon(got))
    assert {f.member for f in TableReader(old)} == {None}
    assert TableReader(old, grid_shape=(50, 60)).with_shapes(spec, cells="touched").to_table().num_rows > 0


def test_conflicting_malformed_and_foreign_entries_are_ignored():
    a = {"key": "k1", "gridType": "lambert", "Ni": 3, "Nj": 2, "points": 6, "radius_km": 6371.0}
    b = dict(a, Ni=2, Nj=3)
    ok = {"key": "k2", "gridType": "x", "Ni": 2**31 - 1, "Nj": -4, "points": 6, "radius_km": None}
    parts = [
        {GRIDS_KEY: json.dumps([a, ok]).encode(), MESSAGES_KEY: json.dumps({"1": {"forecast_date": "2024-01-01T06:00:00", "modelNo": 2}}).encode()},
        {GRIDS_KEY: json.dumps([a]).encode(), MESSAGES_KEY: json.dumps({"1": {"forecast_date": "2024-01-01T06:00:00", "modelNo": 2}}).encode()},
        {GRIDS_KEY: json.dumps([b, 5, {"nokey": 1}]).encode(), MESSAGES_KEY: json.dumps({"2": {"modelNo": 1}, "x": {}, "3": 4}).encode()},
        {GRIDS_KEY: b"not json", MESSAGES_KEY: b"[1]"},
        {b"other": b"x"},
        None,
    ]
    meta = TableMetadata(parts)
    # k1 is said two ways about its shape: only the shape is unknown, what both say is kept
    assert set(meta.grids) == {"k1", "k2"}
    k1 = meta.grids["k1"]
    assert (k1.ni, k1.nj, k1.grid_type, k1.radius_km, k1.points) == (None, None, "lambert", 6371.0, 6)
    assert k1.shape(6) is None
    assert (meta.grids["k2"].ni, meta.grids["k2"].nj, meta.grids["k2"].grid_type) == (None, None, "x")
    assert meta.grids["k2"].shape(6) is None
    assert set(meta.messages) == {1, 2}
    assert meta.messages[1].forecast_date == datetime.datetime(2024, 1, 1, 6) and meta.messages[1].model_no == 2
    assert meta.messages[2].forecast_date is None and meta.messages[2].model_no == 1
    assert not TableMetadata([{b"other": b"x"}])


def test_entries_which_agree_are_one_and_a_conflict_in_one_file_is_dropped(tmp_path):
    result = export(GribReader(str(LAMBERT)), tmp_path, "long", max_rows_per_file=4000)
    assert len(result.files) > 1
    ok = TableReader(result.path)
    assert all(g.info is not None for g in ok._all_grids())
    # one file says another shape for a grid: that grid's shape is unknown (the rest of its entry is kept), not the reader
    name = result.files[0]
    table = pq.read_table(name)
    kept = footer(name)
    entries = json.loads(kept[GRIDS_KEY])
    entries[0]["Ni"] = 30
    entries[0]["Nj"] = 100
    pq.write_table(table.replace_schema_metadata({**kept, GRIDS_KEY: json.dumps(entries).encode()}), name)
    broken = TableReader(result.path)
    infos = {g.grid_id: g.info for g in broken._all_grids()}
    info = infos[entries[0]["key"]]
    assert info is not None and (info.ni, info.nj) == (None, None) and info.radius_km == entries[0]["radius_km"]


def test_metadata_is_read_from_footers_only_and_once(tmp_path, monkeypatch):
    result = export(GribReader(str(LAMBERT)), tmp_path, "long")
    calls = []
    real = pq.read_metadata
    monkeypatch.setattr(pq, "read_metadata", lambda *a, **k: calls.append(a) or real(*a, **k))
    import gribtoarrow._table as table_module

    monkeypatch.setattr(table_module._pq, "read_metadata", pq.read_metadata)
    reader = TableReader(result.path)
    assert not calls  # nothing is read before it is needed
    reader.table_metadata()
    reader.table_metadata()
    reader._all_grids()
    assert len(calls) == len(result.files)


def test_tables_of_an_in_memory_source_have_no_metadata():
    table = GribReader(str(LAMBERT)).to_table()
    assert not TableReader(table).table_metadata()
    assert not TableReader(pads.dataset(table)).table_metadata()


@pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")
def test_a_zarr_export_records_its_grid_and_run(tmp_path):
    from test_zarr_reader import open_store

    source = open_store("era5_like_v2").where(variable="2m_temperature")
    expected = source.to_table()
    result = source.to_parquet(str(tmp_path / "zarr"))
    meta = metadata_of(result)
    (info,) = meta.grids.values()
    assert info.grid_type == "zarr" and info.points == len(set(zip(expected["Latitudes"].to_pylist(), expected["Longitudes"].to_pylist())))
    assert info.radius_km == 6371.229 and (info.nj, info.ni) == TableReader(result.path)._all_grids()[0].shape
    assert meta.messages and all(m.model_no is None and m.forecast_date is not None for m in meta.messages.values())
    assert canon(pq.read_table(result.path).replace_schema_metadata(None)).equals(canon(expected))


@pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")
def test_a_curvilinear_zarr_export_gets_touched_cells_back(tmp_path):
    from test_zarr_reader import open_store

    probe = open_store("curvilinear_v2")
    names = sorted({f.variable for f in probe})
    table = open_store("curvilinear_v2").where(variable=names[0]).to_table()
    spec = shape_for(table)
    result = open_store("curvilinear_v2").where(variable=names[0]).to_parquet(str(tmp_path / "curv"))
    (info,) = metadata_of(result).grids.values()
    assert info.ni is not None and info.nj is not None and info.ni * info.nj == info.points
    for cells in ("centre", "touched", "fraction"):
        expected = open_store("curvilinear_v2").where(variable=names[0]).with_shapes(spec, cells=cells).to_table()
        got = TableReader(result.path).with_shapes(spec, cells=cells).to_table()
        assert expected.num_rows > 0
        same(canon(expected), canon(got), skip=("modelNo", "forecast_date", "message_id"))
