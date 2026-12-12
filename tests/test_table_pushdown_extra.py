"""Pushdown and streaming for ``TableReader``, second pass (issue #43, phase 5): the edges which
``test_table_pushdown.py`` does not reach.

* streaming across window boundaries, with the window and threshold constants monkeypatched so that fields straddle
  windows, and the fields of a stream kept after later windows;
* one ``TableReader`` configured, then reconfigured, between passes (locations, shapes, ``where`` widened, narrowed,
  or set after a whole pass);
* spatial pushdown on a normalized export with mixed grids, masked points, shapes outside every grid, the two-part
  and ``grids=`` inputs, and a radius / grid argument;
* one-shot streams: ``list()`` of a stream, ``len()`` first, a DuckDB ``ORDER BY`` with ``where``, ungrouped rows in a
  ``for`` loop;
* a corrupt row of a field which ``where`` excludes is not read, and a corrupt row of an included field raises the
  same error as before.

Every result is compared with the reader with pushdown switched off (``reader._pushdown = False``) and with
``stream=False``. Nothing here depends on the order of a directory listing or of ``ParquetResult.files``.
"""

import random
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
from test_table_pushdown import (
    MULTI,
    NAIVE,
    box,
    canon,
    long_table,
    normalized_tables,
    plain,
    shapes_for,
    stations,
    write_files,
    write_hive,
)

from gribtoarrow import GribReader, export_grids, open_table
from gribtoarrow import _table as table_module

HERE = Path(__file__).resolve().parent
MISSING = HERE / "missing_values.grib"
MIXED = HERE / "lambert_mixed_regular.grib"


# ---------------------------------------------------------------------------------------------------------------------
# fixtures and helpers
# ---------------------------------------------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def root(tmp_path_factory):
    """The synthetic export of test_table_pushdown.py (long, normalized, hive) plus a copy with a label per field."""
    base = tmp_path_factory.mktemp("extra")
    table = long_table()
    grid, values = normalized_tables()
    write_files(table, base / "dir")
    write_hive(table, base / "hive", ["shortName"])
    pq.write_table(table, base / "t.parquet", row_group_size=300)
    write_files(grid, base / "norm" / "grid", 1)
    write_files(values, base / "norm" / "values")
    labels = [f"run-{m % 3}" for m in table["message_id"].to_pylist()]  # constant over each field
    write_files(table.append_column("label", pa.array(labels)), base / "labelled")
    return base


def window(reader, rows: int):
    reader._window_rows = rows
    return reader


def whole(root: Path, kind: str, **options):
    return plain(open_table(root / kind, stream=False, **options))


def streamed(root: Path, kind: str, rows: int = 700, **options):
    return window(open_table(root / kind, stream=True, **options), rows)


def stream_of(table: pa.Table, rows: int = 400) -> pa.RecordBatchReader:
    return pa.RecordBatchReader.from_batches(table.schema, table.to_batches(max_chunksize=rows))


def ordered(table: pa.Table) -> pa.Table:
    return table.sort_by([("message_id", "ascending")])


def fields_by_identity(reader) -> dict:
    """Each field's identity (its id and the properties ``where`` tests) and its own rows."""
    out = {}
    for field in reader:
        key = (field.field_id, field.variable, field.level, field.valid_time, field.step, field.member, field.grid_id)
        out[key] = field.get_data()
    return out


def same_fields(got: dict, want: dict) -> bool:
    return got.keys() == want.keys() and all(got[k].equals(want[k]) for k in got)


# ---------------------------------------------------------------------------------------------------------------------
# 1. streaming across window boundaries
# ---------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("kind", ["dir", "hive", "norm", "t.parquet"])
def test_a_low_threshold_streams_by_default_and_equals_the_whole_table(root, monkeypatch, kind):
    """The automatic switch to streaming (``_STREAM_ROWS``), with the threshold at one row and a window of 700 rows."""
    monkeypatch.setattr(table_module, "_STREAM_ROWS", 1)
    monkeypatch.setattr(table_module, "_WINDOW_ROWS", 700)
    reader = open_table(root / kind)
    got = reader.to_table()
    assert reader.scans > 1  # the first pass and the windows: it streamed
    assert canon(got).equals(canon(whole(root, kind).to_table()))


def test_stream_false_at_a_low_threshold_reads_the_table_whole(root, monkeypatch):
    monkeypatch.setattr(table_module, "_STREAM_ROWS", 1)
    monkeypatch.setattr(table_module, "_WINDOW_ROWS", 700)
    reader = open_table(root / "dir", stream=False)
    reader.to_table()
    assert reader.scans == 1


@pytest.mark.parametrize("rows", [1, 9, 97, 500, 1001, 3599, 3600, 10**6])
@pytest.mark.parametrize("kind", ["dir", "norm"])
def test_every_window_size_gives_the_same_fields(root, kind, rows):
    """Windows of one row, of a field, of a few fields and of everything: each field has the same rows as the whole."""
    got = fields_by_identity(streamed(root, kind, rows))
    want = fields_by_identity(whole(root, kind))
    assert len(want) == 144
    assert same_fields(got, want)
    assert canon(streamed(root, kind, rows).to_table()).equals(canon(whole(root, kind).to_table()))


@pytest.mark.parametrize("kind", ["dir", "norm"])
def test_len_of_a_stream_is_the_number_of_fields_with_and_without_where(root, kind):
    reader = streamed(root, kind, 500)
    assert len(reader) == len(whole(root, kind))
    selected = streamed(root, kind, 500).where(variable="msl", level=[0, 850])
    assert len(selected) == len(whole(root, kind).where(variable="msl", level=[0, 850]))


@pytest.mark.parametrize("options", [{"names": "v1"}, {"longitudes": "file"}, {"missing": -1.0}])
@pytest.mark.parametrize("kind", ["dir", "norm"])
def test_names_longitudes_and_missing_stream_equal(root, kind, options):
    got = streamed(root, kind, 600, **options).to_table()
    want = whole(root, kind, **options).to_table()
    assert canon(got).equals(canon(want))


def test_keep_carries_the_same_values_through_windows(root):
    points = stations(long_table(), 4, seed=3, outside=1)
    got = streamed(root, "labelled", 500, keep=["label"]).with_locations(points, nearest="valid").to_table()
    want = whole(root, "labelled", keep=["label"]).with_locations(points, nearest="valid").to_table()
    assert "label" in got.column_names
    assert canon(got).equals(canon(want))


@pytest.mark.parametrize("kind", ["dir", "norm"])
def test_wide_table_variables_stream_equal(tmp_path, kind):
    """A wide table (one column per variable) read through ``variables=``, streamed in windows of 10 rows."""
    table = pa.table(
        {
            "step": pa.array([s for s in range(6) for _ in range(6)], pa.int64()),
            "Latitudes": [50.0 + j for _ in range(6) for j in range(6)],
            "Longitudes": [5.0 + j for j in range(36)],
            "t2m": [float(i) for i in range(36)],
            "u10": [float(i) * 2 for i in range(36)],
        }
    )
    pq.write_table(table, tmp_path / "w.parquet", row_group_size=7)
    mapping = {"t2m": "2t", "u10": "10u"}
    got = window(open_table(tmp_path / "w.parquet", variables=mapping, stream=True), 10)
    want = plain(open_table(tmp_path / "w.parquet", variables=mapping, stream=False))
    assert canon(got.to_table()).equals(canon(want.to_table()))
    assert sorted(f.variable for f in got) == sorted(f.variable for f in want)


def test_map_with_four_workers_over_a_stream_with_locations(root):
    points = stations(long_table(), 5, seed=7, outside=1)
    for kind in ["dir", "norm"]:
        reader = streamed(root, kind, 600).with_locations(points, nearest="valid", max_distance=50.0)
        got = list(reader.map(lambda f: f.get_data_with_locations(), max_workers=4))
        want = list(
            whole(root, kind).with_locations(points, nearest="valid", max_distance=50.0).map(
                lambda f: f.get_data_with_locations()
            )
        )
        assert len(got) == len(want) == 144
        assert all(canon(g).equals(canon(w)) for g, w in zip(got, want))  # ordered=True: the same order


def test_to_parquet_of_a_stream_with_locations_and_keep_equals_the_whole(root, tmp_path):
    points = stations(long_table(), 4, seed=11)
    a = streamed(root, "labelled", 500, keep=["label"]).with_locations(points, neighbours=2).to_parquet(str(tmp_path / "a"))
    b = plain(open_table(root / "labelled", keep=["label"], stream=False)).with_locations(points, neighbours=2)
    b = b.to_parquet(str(tmp_path / "b"))
    assert a.rows == b.rows
    assert canon(pq.read_table(a.path)).equals(canon(pq.read_table(b.path)))


def test_fields_held_from_early_windows_are_right_after_later_windows(root):
    """Every field of an early window is kept (with its locations and shapes) and asked for after all windows."""
    points = stations(long_table(), 4, seed=5)
    reader = streamed(root, "dir", 500).with_locations(points, neighbours=2)
    held = list(reader)  # every window is read: the fields of the first ones are kept
    want = list(whole(root, "dir").with_locations(points, neighbours=2))
    assert len(held) == len(want)
    for field, other in zip(held, want):
        assert field.get_data().equals(other.get_data())
        assert field.get_data_with_locations().equals(other.get_data_with_locations())


def test_held_fields_of_a_normalized_stream_with_shapes(root):
    shapes = shapes_for(long_table())
    reader = streamed(root, "norm", 400).with_shapes(shapes, cells="touched")
    held = list(reader)
    want = list(plain(open_table(root / "norm", stream=False)).with_shapes(shapes, cells="touched"))
    assert len(held) == len(want)
    for field, other in zip(held, want):
        assert field.get_data_in_shapes().equals(other.get_data_in_shapes())


# ---------------------------------------------------------------------------------------------------------------------
# 2. one reader, configured and reconfigured between passes
# ---------------------------------------------------------------------------------------------------------------------

LOCATION_STEPS = {
    "A": lambda r, p: r.with_locations(p["a"]),
    "B": lambda r, p: r.with_locations(p["b"], neighbours=3),
    "C": lambda r, p: r.with_locations(p["b"], nearest="valid", max_distance=30),
    "D": lambda r, p: r.with_locations(p["b"], nearest="valid", max_distance=30, interpolate="idw", neighbours=4),
    "E": lambda r, p: r.with_locations(p["a"], max_distance=5),
    "S1": lambda r, p: r.with_shapes(p["shapes"], cells="touched"),
    "S2": lambda r, p: r.with_shapes(p["shapes"], cells="fraction", if_empty="skip"),
}


@pytest.fixture(scope="module")
def configs():
    table = long_table()
    return {"a": stations(table, 5, seed=5, outside=1), "b": stations(table, 4, seed=9), "shapes": shapes_for(table)}


@pytest.mark.parametrize("kind", ["dir", "norm", "hive"])
def test_locations_reconfigured_on_one_reader_equal_a_fresh_reader(root, configs, kind):
    reader = streamed(root, kind, 800)
    for key in ["A", "B", "C", "D", "A", "E", "B"]:
        got = LOCATION_STEPS[key](reader, configs).to_table()
        want = LOCATION_STEPS[key](whole(root, kind), configs).to_table()
        assert canon(got).equals(canon(want)), key


@pytest.mark.parametrize("kind", ["dir", "norm"])
def test_shapes_reconfigured_on_one_reader_equal_a_fresh_reader(root, configs, kind):
    reader = streamed(root, kind, 800)
    for key in ["S1", "S2", "S1"]:
        got = LOCATION_STEPS[key](reader, configs).to_table()
        want = LOCATION_STEPS[key](whole(root, kind), configs).to_table()
        assert canon(got).equals(canon(want)), key


@pytest.mark.parametrize("first, second", [("A", "S1"), ("S1", "A")])
def test_shapes_and_locations_on_one_reader_are_refused_either_way(root, configs, first, second):
    """Both are refused in the same way with the pushdown and without it: one reader holds one of the two."""
    messages = []
    for reader in (streamed(root, "norm", 800), plain(open_table(root / "norm", stream=False))):
        LOCATION_STEPS[first](reader, configs).to_table()
        with pytest.raises(ValueError, match="can not be used together") as error:
            LOCATION_STEPS[second](reader, configs)
        messages.append(str(error.value))
    assert messages[0] == messages[1]


# (name, how to apply it to the reader, which is cumulative)
WHERE_STEPS = [
    ("full", None),
    ("2t", {"variable": "2t"}),
    ("msl", {"variable": "msl"}),
    ("all", {"variable": ["2t", "10u", "msl"]}),
    ("lvl", {"level": [0, 850]}),
    ("time", {"valid_time": slice(NAIVE, None)}),
    ("none", {"variable": "nope"}),
    ("msl again", {"variable": "msl"}),
]


def apply_step(reader, step):
    return reader if step is None else reader.where(**step)


@pytest.mark.parametrize("kind", ["dir", "norm", "hive"])
def test_where_widened_narrowed_and_set_after_a_full_pass(root, kind):
    """The same reader over a sequence of ``where`` calls (and whole passes in between): every result equals a fresh
    reader with the same conditions."""
    reader = streamed(root, kind, 600)
    applied = []
    for name, step in WHERE_STEPS:
        if name == "full":
            assert same_fields(fields_by_identity(reader), fields_by_identity(whole(root, kind)))
            continue
        reader = apply_step(reader, step)
        applied.append(step)
        want = whole(root, kind)
        for past in applied:
            want = apply_step(want, past)
        got = reader.to_table()
        assert canon(got).equals(canon(want.to_table())), name
        assert len(reader) == len(want), name


def test_where_before_and_after_locations_on_one_reader(root, configs):
    points = configs["b"]
    for kind in ["dir", "norm"]:
        reader = streamed(root, kind, 600).where(variable="msl").with_locations(points)
        got = reader.to_table()
        want = whole(root, kind).where(variable="msl").with_locations(points).to_table()
        assert canon(got).equals(canon(want))
        reader = streamed(root, kind, 600).with_locations(points).where(variable=["2t", "msl"], level=500)
        got = reader.to_table()
        want = whole(root, kind).with_locations(points).where(variable=["2t", "msl"], level=500).to_table()
        assert canon(got).equals(canon(want))


# ---------------------------------------------------------------------------------------------------------------------
# 3. spatial pushdown on normalized exports
# ---------------------------------------------------------------------------------------------------------------


def export(path: Path, target: Path) -> Path:
    GribReader(str(path)).to_parquet(str(target), layout="normalized")
    return target


def pushed_and_plain(make, path: Path):
    """``make(reader)`` on the reader with pushdown and on the same reader without it."""
    return make(open_table(path)), make(plain(open_table(path)))


def test_mixed_grids_export_with_message_id_equals_plain(tmp_path):
    path = export(MULTI, tmp_path / "multi")
    long = GribReader(str(MULTI)).to_table()
    points = stations(long, 6, seed=2, outside=1)
    for make in [
        lambda r: r.with_locations(points, nearest="valid", neighbours=3).to_table(),
        lambda r: r.with_locations(points, interpolate="idw", neighbours=4).to_table(),
        lambda r: r.with_shapes(shapes_for(long), cells="fraction").to_table(),
        lambda r: r.where(variable=["2t", "msl"]).with_locations(points).to_table(),
        lambda r: r.to_table(identity_columns=True),
    ]:
        got, want = pushed_and_plain(make, path)
        assert canon(got).equals(canon(want))


def test_mixed_grids_match_the_grib_reader_on_locations(tmp_path):
    """The normalized export of ``multi_version_multi_grids.grib`` gives the values GribReader gives for the points."""
    path = export(MULTI, tmp_path / "multi")
    points = stations(GribReader(str(MULTI)).to_table(), 4, seed=4)
    got = open_table(path).with_locations(points).to_table()
    want = GribReader(str(MULTI)).with_locations(points).to_table()
    assert got.column_names == want.column_names
    got, want = canon(got), canon(want)
    rest = [name for name in got.column_names if name != "distance"]
    assert got.select(rest).equals(want.select(rest))
    # the distances agree to float noise (about 1e-11 relative): the two readers sum them in another order
    assert got["distance"].to_pylist() == pytest.approx(want["distance"].to_pylist(), rel=1e-9)


def test_masked_points_with_nearest_valid_equal_plain_and_grib(tmp_path):
    path = export(MISSING, tmp_path / "missing")
    long = GribReader(str(MISSING)).to_table()
    masked = long.filter(pc.is_null(long["Values"]))
    assert masked.num_rows > 0
    picks = masked.slice(0, 6)
    points = pa.table(
        {
            "name": [f"m{i}" for i in range(picks.num_rows)],
            "lat": [v + 0.01 for v in picks["Latitudes"].to_pylist()],
            "lon": [v - 0.01 for v in picks["Longitudes"].to_pylist()],
        }
    )
    for options in [{"nearest": "valid"}, {"nearest": "cell"}, {"nearest": "valid", "max_distance": 3.0}]:
        got, want = pushed_and_plain(lambda r: r.with_locations(points, **options).to_table(), path)
        assert canon(got).equals(canon(want)), options


def test_a_location_on_a_masked_point_with_cell_is_null_either_way(tmp_path):
    path = export(MISSING, tmp_path / "missing")
    long = GribReader(str(MISSING)).to_table()
    masked = long.filter(pc.is_null(long["Values"])).slice(0, 1)
    points = pa.table({"name": ["m"], "lat": masked["Latitudes"].to_pylist(), "lon": masked["Longitudes"].to_pylist()})
    got, want = pushed_and_plain(lambda r: r.with_locations(points, nearest="cell").to_table(), path)
    assert canon(got).equals(canon(want))
    assert got.num_rows > 0 and set(got["value"].to_pylist()) == {None}  # the nearest point is masked in every field


def test_a_shape_far_outside_every_grid_with_if_empty_nearest_and_skip(root):
    far = {"far": box(100.0, -60.0, 101.0, -59.0)}
    for if_empty in ["nearest", "skip"]:
        for kind in ["norm", "dir"]:
            got = streamed(root, kind, 600).with_shapes(far, if_empty=if_empty).to_table()
            want = whole(root, kind).with_shapes(far, if_empty=if_empty).to_table()
            assert canon(got).equals(canon(want)), (kind, if_empty)


def test_most_of_a_grid_needed_falls_back_and_still_equals_plain(root):
    """A shape over the whole grid, and every grid point as a location: more than half of each grid is needed."""
    table = long_table()
    lat = table["Latitudes"].to_pylist()
    lon = table["Longitudes"].to_pylist()
    everything = {"all": box(min(lon) - 1, min(lat) - 1, max(lon) + 1, max(lat) + 1)}
    points = pa.table({"name": [f"g{i}" for i in range(len(lat))], "lat": lat, "lon": lon})
    for make in [lambda r: r.with_shapes(everything, cells="touched").to_table(), lambda r: r.with_locations(points).to_table()]:
        got = make(streamed(root, "norm", 600))
        want = make(whole(root, "norm"))
        assert canon(got).equals(canon(want))


def test_grids_argument_and_two_part_input_equal_plain(tmp_path):
    path = export(MULTI, tmp_path / "multi")
    points = stations(GribReader(str(MULTI)).to_table(), 5, seed=6)
    grids = export_grids(path)
    inputs = {
        "values and grid": lambda: open_table(values=path / "values", grid=path / "grid"),
        "values, grid and grids": lambda: open_table(values=path / "values", grid=path / "grid", grids=grids),
    }
    for name, make in inputs.items():
        got = make().with_locations(points, nearest="valid").to_table()
        want = plain(make()).with_locations(points, nearest="valid").to_table()
        assert canon(got).equals(canon(want)), name


def test_radius_argument_on_a_mixed_lambert_export(tmp_path):
    path = export(MIXED, tmp_path / "mixed")
    long = GribReader(str(MIXED)).to_table()
    points = stations(long, 4, seed=8)
    shapes = shapes_for(long)
    for options in [{"radius": 6000.0}, {}]:
        got = open_table(path, **options).with_locations(points, neighbours=2).to_table()
        want = plain(open_table(path, **options)).with_locations(points, neighbours=2).to_table()
        assert canon(got).equals(canon(want)), options
        got = open_table(path, **options).with_shapes(shapes, cells="touched").to_table()
        want = plain(open_table(path, **options)).with_shapes(shapes, cells="touched").to_table()
        assert canon(got).equals(canon(want)), options


# ---------------------------------------------------------------------------------------------------------------------
# 4. one-shot streams
# ---------------------------------------------------------------------------------------------------------------------


@pytest.mark.xfail(
    raises=RuntimeError,
    strict=True,
    reason="library bug: list() asks len() after iter() has spent a one-shot stream read with stream=True, and "
    "len() reads the spent stream (gribtoarrow/_table.py: __len__ -> _ensure_loaded -> _load -> _Source.read -> "
    "_materialise raises). [f for f in reader] and list(iter(reader)) work",
)
def test_list_of_an_ordered_one_shot_stream_is_its_fields(root):
    reader = window(open_table(stream_of(ordered(long_table())), stream=True), 700)
    assert len(list(reader)) == 144


def test_a_for_loop_over_the_same_stream_gives_the_fields(root):
    reader = window(open_table(stream_of(ordered(long_table())), stream=True), 700)
    fields = [f for f in reader]
    assert len(fields) == 144
    assert same_fields(fields_by_identity(fields), fields_by_identity(whole(root, "dir")))


def test_len_before_a_one_shot_stream_is_read_then_iterated(root):
    reader = window(open_table(stream_of(ordered(long_table())), stream=True), 700)
    assert len(reader) == 144
    assert canon(reader.to_table()).equals(canon(whole(root, "dir").to_table()))


def test_ungrouped_rows_in_a_for_loop_are_a_value_error_not_wrong_fields():
    table = long_table()
    shuffled = table.take(pa.array(random.Random(12).sample(range(table.num_rows), table.num_rows)))
    reader = window(open_table(stream_of(shuffled), stream=True), 700)
    with pytest.raises(ValueError, match="ORDER BY"):
        for _ in reader:
            pass


def test_a_one_shot_stream_with_where_locations_and_names_equals_plain(root, configs):
    stream = window(open_table(stream_of(ordered(long_table())), stream=True, names="v1"), 500)
    got = stream.where(variable=["2t", "msl"], level=[0, 500]).with_locations(configs["b"]).to_table()
    want = (
        plain(open_table(root / "dir", names="v1", stream=False))
        .where(variable=["2t", "msl"], level=[0, 500])
        .with_locations(configs["b"])
        .to_table()
    )
    assert canon(got).equals(canon(want))


def test_a_duckdb_order_by_relation_with_where_and_locations_equals_plain(root, configs):
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.register("values_table", long_table())
    relation = con.sql("select * from values_table order by message_id")
    reader = window(open_table(relation, stream=True), 500)
    got = reader.where(variable="msl").with_locations(configs["a"], nearest="valid").to_table()
    want = plain(open_table(root / "dir", stream=False)).where(variable="msl").with_locations(configs["a"], nearest="valid")
    assert canon(got).equals(canon(want.to_table()))
    assert reader.rows_read > 0


def test_a_second_pass_over_a_one_shot_stream_is_a_runtime_error_not_nothing(root):
    reader = window(open_table(stream_of(ordered(long_table())), stream=True), 700)
    assert len(list(iter(reader))) == 144
    with pytest.raises(RuntimeError, match="read already"):
        list(iter(reader))


# ---------------------------------------------------------------------------------------------------------------------
# 5. corrupt rows of excluded and included fields
# ---------------------------------------------------------------------------------------------------------------------


def corrupt(tmp_path: Path, column: str, value) -> Path:
    """A normalized export whose first ``msl`` row (a row of ``values/``) has ``column`` set to ``value``."""
    grid, values = normalized_tables()
    names = values["shortName"].cast(pa.string()).to_pylist()
    at = names.index("msl")
    row = values.slice(at, 1)
    index = row.column_names.index(column)
    row = row.set_column(index, column, pa.array([value], row.schema.field(column).type))
    spliced = pa.concat_tables([values.slice(0, at + 1), row, values.slice(at + 1)])
    write_files(grid, tmp_path / "grid", 1)
    write_files(spliced, tmp_path / "values")
    return tmp_path


def error_of(reader):
    try:
        reader.to_table()
    except ValueError as error:
        return str(error)
    return None


@pytest.mark.parametrize(
    "column, value, message",
    [("grid_id", 99, "grid_id [99]"), ("point", 999, "beyond the 20 points")],
)
def test_a_corrupt_row_of_an_excluded_field_is_not_read(root, tmp_path, column, value, message):
    path = corrupt(tmp_path, column, value)
    assert message in error_of(plain(open_table(path)).where(variable="2t"))  # the plain reader reads every row
    got = open_table(path).where(variable="2t").to_table()
    want = whole(root, "norm").where(variable="2t").to_table()  # the clean export
    assert canon(got).equals(canon(want))
    assert error_of(open_table(path).where(variable="2t").with_locations(stations(long_table(), 3, seed=2))) is None


@pytest.mark.parametrize(
    "column, value, message",
    [("grid_id", 99, "grid_id [99]"), ("point", 999, "beyond the 20 points")],
)
def test_a_corrupt_row_of_an_included_field_raises_as_before(tmp_path, column, value, message):
    path = corrupt(tmp_path, column, value)
    pushed = error_of(open_table(path).where(variable="msl"))
    off = error_of(plain(open_table(path)).where(variable="msl"))
    assert pushed is not None and message in pushed
    assert pushed == off
    assert error_of(open_table(path)) == error_of(plain(open_table(path)))


def test_a_corrupt_point_the_locations_leave_out_is_not_read(root, tmp_path):
    """Documented: the points which the locations need are the only ones read, so a row at a point no location needs
    raises nothing (the plain reader reads it and raises)."""
    path = corrupt(tmp_path, "point", 999)
    points = stations(long_table(), 3, seed=3)
    got = open_table(path).where(variable="msl").with_locations(points).to_table()
    with pytest.raises(ValueError, match="beyond the 20 points"):
        plain(open_table(path)).where(variable="msl").with_locations(points).to_table()
    want = whole(root, "norm").where(variable="msl").with_locations(points).to_table()
    assert canon(got).equals(canon(want))
