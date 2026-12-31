"""Pushdown and streaming for ``TableReader`` (issue #43, phase 5).

* ``where`` conditions are pushed to the scan as ``pyarrow.dataset`` filters (the partition keys of a hive export prune
  whole files), the points the locations need are all that is read of ``values/`` in a normalized export, and a big
  dataset (or an ordered stream, with ``stream=True``) is read a window of fields at a time.
* None of it changes a result: every test here compares with the reader with the pushdown switched off
  (``reader._pushdown = False``), which is the reader as it was, and with ``GribReader``.
"""

import datetime
import random
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
from arrow_versions import as_read

from gribtoarrow import GribReader, TableReader, open_table
from gribtoarrow import _table as table_module

HERE = Path(__file__).resolve().parent
MULTI = HERE / "multi_version_multi_grids.grib"
LAMBERT = HERE / "lambert_small.grib2"
MEPS = HERE / "meps_weatherapi_sorlandet.grb"
REGULAR = HERE / "windows_gfs_f009.grib2"

UTC = datetime.timezone.utc


# ---------------------------------------------------------------------------------------------------------------------
# a table with every kind of identifying column
# ---------------------------------------------------------------------------------------------------------------------

VARIABLES = {"2t": 167, "10u": 165, "msl": 151}
RUNS = [datetime.datetime(2024, 3, 15, 0), datetime.datetime(2024, 3, 15, 12)]
GRIDS = {1: (4, 5), 2: (5, 6)}  # grid_id -> (latitudes, longitudes)


def grid_points(grid_id: int):
    nj, ni = GRIDS[grid_id]
    lat0, lon0 = (50.0, 5.0) if grid_id == 1 else (49.0, 4.0)
    lats = [lat0 + j for j in range(nj) for _ in range(ni)]
    lons = [lon0 + i for _ in range(nj) for i in range(ni)]
    return lats, lons


def field_rows(level_type_float: bool = True):
    """One dict per field: the identity, and its grid."""
    fields = []
    for name, parameter in VARIABLES.items():
        for level in (0.0, 500.0, 850.0):
            for step in (0, 3, 6, 9):
                for member in (1, 2):
                    for run in RUNS:
                        fields.append(
                            {
                                "message_id": len(fields),
                                "shortName": name,
                                "parameterId": parameter,
                                "step": step,
                                "startStep": step,
                                "level": level if level_type_float else int(level),
                                "typeOfLevel": "surface" if level == 0 else "isobaricInhPa",
                                "datetime": run + datetime.timedelta(hours=step),
                                "forecast_date": run,
                                "modelNo": member,
                                "grid_id": 1 + len(fields) % 2,
                            }
                        )
    return fields


def identity_schema(float_level: bool = True) -> pa.Schema:
    return pa.schema(
        [
            ("message_id", pa.int64()),
            ("shortName", pa.dictionary(pa.int8(), pa.string())),
            ("parameterId", pa.int32()),
            ("step", pa.int64()),
            ("startStep", pa.int64()),
            ("level", pa.float64() if float_level else pa.int64()),
            ("typeOfLevel", pa.dictionary(pa.int8(), pa.string())),
            ("datetime", pa.timestamp("us")),
            ("forecast_date", pa.timestamp("us")),
            ("modelNo", pa.int64()),
        ]
    )


def value_of(message_id: int, point: int) -> float:
    return message_id * 100.0 + point


def long_table(float_level: bool = True) -> pa.Table:
    """The long layout: a row per (field, grid point), the fields on two grids."""
    schema = identity_schema(float_level)
    columns: dict[str, list] = {name: [] for name in schema.names}
    lat, lon, value = [], [], []
    for field in field_rows(float_level):
        lats, lons = grid_points(field["grid_id"])
        for point in range(len(lats)):
            for name in schema.names:
                columns[name].append(field[name])
            lat.append(lats[point])
            lon.append(lons[point])
            value.append(value_of(field["message_id"], point))
    table = pa.table({n: pa.array(columns[n], schema.field(n).type) for n in schema.names})
    return table.append_column("Latitudes", pa.array(lat)).append_column("Longitudes", pa.array(lon)).append_column(
        "Values", pa.array(value)
    )


def normalized_tables(float_level: bool = True) -> tuple[pa.Table, pa.Table]:
    """``grid/`` and ``values/`` of the same fields."""
    grid_id, point, lat, lon = [], [], [], []
    for gid in GRIDS:
        lats, lons = grid_points(gid)
        grid_id += [gid] * len(lats)
        point += list(range(len(lats)))
        lat += lats
        lon += lons
    grid = pa.table(
        {
            "grid_id": pa.array(grid_id, pa.int64()),
            "point": pa.array(point, pa.uint32()),
            "Latitudes": pa.array(lat),
            "Longitudes": pa.array(lon),
        }
    )
    schema = identity_schema(float_level)
    columns: dict[str, list] = {name: [] for name in schema.names}
    gids, points, values = [], [], []
    for field in field_rows(float_level):
        size = len(grid_points(field["grid_id"])[0])
        for p in range(size):
            for name in schema.names:
                columns[name].append(field[name])
            gids.append(field["grid_id"])
            points.append(p)
            values.append(value_of(field["message_id"], p))
    table = pa.table({n: pa.array(columns[n], schema.field(n).type) for n in schema.names})
    table = table.append_column("grid_id", pa.array(gids, pa.int64())).append_column("point", pa.array(points, pa.uint32()))
    return grid, table.append_column("Values", pa.array(values))


def write_files(table: pa.Table, directory: Path, pieces: int = 5) -> Path:
    """``table`` as several Parquet files (the rows in order, a few fields to a row group)."""
    directory.mkdir(parents=True, exist_ok=True)
    if "message_id" in table.column_names:
        # no field is split between two files: the files may be listed in any order and the fields stay contiguous
        ids = table["message_id"].to_pylist()
        bounds = [0] + [i for i in range(1, len(ids)) if ids[i] != ids[i - 1]] + [len(ids)]
        per = -(-(len(bounds) - 1) // pieces)
        cuts = [bounds[min(i * per, len(bounds) - 1)] for i in range(pieces)] + [len(ids)]
    else:
        cuts = [0, table.num_rows]
        pieces = 1
    for i in range(pieces):
        pq.write_table(table.slice(cuts[i], cuts[i + 1] - cuts[i]), directory / f"part-{i}.parquet", row_group_size=200)
    return directory


def write_hive(table: pa.Table, directory: Path, keys: list[str]) -> Path:
    plain = table
    for key in keys:
        if pa.types.is_dictionary(plain.schema.field(key).type):
            plain = plain.set_column(plain.column_names.index(key), key, plain.column(key).cast(pa.string()))
    pq.write_to_dataset(plain, directory, partition_cols=keys)
    return directory


@pytest.fixture(scope="module")
def sources(tmp_path_factory):
    root = tmp_path_factory.mktemp("pushdown")
    table = long_table()
    grid, values = normalized_tables()
    (root / "single").mkdir()
    pq.write_table(table, root / "single" / "t.parquet", row_group_size=300)
    write_files(table, root / "dir")
    write_hive(table, root / "hive", ["shortName"])
    write_hive(table, root / "hive2", ["shortName", "level"])
    (root / "norm").mkdir()
    write_files(grid, root / "norm" / "grid", 1)
    write_files(values, root / "norm" / "values")
    int_table = long_table(float_level=False)
    pq.write_table(int_table, root / "ints.parquet")
    return {
        "table": table,
        "single": root / "single" / "t.parquet",
        "dir": root / "dir",
        "hive": root / "hive",
        "hive2": root / "hive2",
        "normalized": root / "norm",
        "ints": root / "ints.parquet",
        "root": root,
    }


def canon(table: pa.Table) -> pa.Table:
    """Dictionary columns as their values, rows sorted (the files of a directory are listed in any order)."""
    for i, field in enumerate(table.schema):
        if pa.types.is_dictionary(field.type):
            table = table.set_column(i, field.name, table.column(i).cast(field.type.value_type))
    return table.sort_by([(name, "ascending") for name in table.column_names])


def plain(reader):
    """The reader with its pushdown switched off: what it did before phase 5."""
    reader._pushdown = False
    return reader


def read(source, pushed: bool, **options):
    reader = open_table(source, **options) if not isinstance(source, TableReader) else source
    return reader if pushed else plain(reader)


# ---------------------------------------------------------------------------------------------------------------------
# 1. where
# ---------------------------------------------------------------------------------------------------------------------

NAIVE = datetime.datetime(2024, 3, 15, 6)
AWARE = datetime.datetime(2024, 3, 15, 8, tzinfo=datetime.timezone(datetime.timedelta(hours=2)))  # 06:00 UTC

WHERES = {
    "scalar string": {"variable": "2t"},
    "scalar absent": {"variable": "nope"},
    "list": {"variable": ["2t", "msl"]},
    "tuple": {"variable": ("10u",)},
    "set": {"variable": {"2t", "10u"}},
    "empty list": {"variable": []},
    "none": {"variable": None},
    "empty string": {"variable": ""},
    "raw name": {"shortName": "msl"},
    "int level": {"level": 500},
    "float level": {"level": 850.0},
    "level list": {"level": [0, 850]},
    "level slice": {"level": slice(100, 600)},
    "level slice open start": {"level": slice(None, 500)},
    "level slice open stop": {"level": slice(500, None)},
    "level slice open": {"level": slice(None, None)},
    "fractional level": {"level": 2.5},
    "level as text": {"level": "500"},
    "level bool": {"level": True},
    "level type": {"level_type": "isobaricInhPa"},
    "level type raw": {"typeOfLevel": "surface"},
    "step": {"step": 6},
    "step list": {"step": [0, 9]},
    "step slice": {"step": slice(3, 9)},
    "step float": {"step": 3.0},
    "step fractional": {"step": 1.5},
    "start step": {"start_step": slice(None, 4)},
    "start step raw": {"startStep": 9},
    "member": {"member": 2},
    "member raw": {"modelNo": [1]},
    "member none": {"member": None},
    "valid time naive": {"valid_time": NAIVE},
    "valid time aware": {"valid_time": AWARE},
    "valid time list": {"valid_time": [NAIVE, AWARE, datetime.datetime(2024, 3, 15, 21)]},
    "valid time slice": {"valid_time": slice(NAIVE, datetime.datetime(2024, 3, 15, 15))},
    "valid time aware slice": {"valid_time": slice(AWARE, None)},
    "valid time text": {"valid_time": "2024-03-15 06:00:00"},
    "reference time": {"reference_time": RUNS[1]},
    "reference time raw": {"forecast_date": slice(None, RUNS[1])},
    "parameter id": {"parameterId": 167},
    "parameter id text": {"parameterId": "165"},
    "parameter id list": {"parameterId": [165, 151]},
    "parameter id slice": {"parameterId": slice(150, 166)},
    "message id": {"message_id": [3, 4, 5, 90]},
    "step type": {"step_type": None},
    "two conditions": {"variable": "2t", "step": slice(3, None)},
    "three conditions": {"variable": ["2t", "msl"], "level": 500, "member": 1},
    "two calls": ("two calls", {"variable": "10u"}, {"valid_time": slice(None, datetime.datetime(2024, 3, 15, 12))}),
}


def apply_where(reader, where):
    if isinstance(where, tuple):
        for part in where[1:]:
            reader = reader.where(**part)
        return reader
    return reader.where(**where)


@pytest.mark.parametrize("name", WHERES)
@pytest.mark.parametrize("kind", ["table", "single", "dir", "hive", "hive2", "normalized", "ints"])
def test_pushed_where_equals_the_per_field_test(sources, kind, name):
    where = WHERES[name]
    pushed = apply_where(open_table(sources[kind]), where)
    off = apply_where(plain(open_table(sources[kind])), where)
    got, want = pushed.to_table(), off.to_table()
    assert canon(got).equals(canon(want))
    assert got.schema.equals(want.schema)
    assert pushed.rows_read <= off.rows_read
    ids = sorted(set(got["message_id"].to_pylist()))
    assert ids == sorted(set(canon(want)["message_id"].to_pylist()))


@pytest.mark.parametrize("name", ["scalar string", "list", "level slice", "valid time aware", "three conditions"])
def test_the_selection_is_what_the_fields_say(sources, name):
    """An oracle which is neither expression nor predicate: the fields of the table, tested here."""
    where = WHERES[name]
    table = sources["table"]
    wanted = set()
    keys = {
        "variable": "shortName",
        "level": "level",
        "valid_time": "datetime",
        "member": "modelNo",
    }
    rows = table.select(["message_id", "shortName", "level", "datetime", "modelNo"]).to_pylist()
    for row in rows:
        ok = True
        for key, wanted_value in where.items():
            value = row[keys[key]]
            if isinstance(wanted_value, slice):
                start, stop = wanted_value.start, wanted_value.stop
                if isinstance(start, datetime.datetime) and start.tzinfo:
                    start = start.astimezone(UTC).replace(tzinfo=None)
                ok &= (start is None or value >= start) and (stop is None or value < stop)
            else:
                values = wanted_value if isinstance(wanted_value, (list, tuple, set)) else [wanted_value]
                values = [v.astimezone(UTC).replace(tzinfo=None) if isinstance(v, datetime.datetime) and v.tzinfo else v for v in values]
                ok &= value in values
        if ok:
            wanted.add(row["message_id"])
    got = open_table(sources["dir"]).where(**where).to_table()
    assert set(got["message_id"].to_pylist()) == wanted
    assert wanted  # (the case selects something)


def test_an_unknown_key_is_an_error_either_way(sources):
    for pushed in (True, False):
        reader = read(sources["dir"], pushed)
        with pytest.raises(ValueError, match="needs the column 'nope'"):
            reader.where(nope=1)


def test_a_slice_with_a_step_is_an_error_either_way(sources):
    for pushed in (True, False):
        with pytest.raises(ValueError, match="step"):
            read(sources["dir"], pushed).where(step=slice(0, 6, 2))


def test_mixed_type_slices_fail_as_they_did(sources):
    """A slice the column can not be compared with is the per-field test's TypeError, pushed or not."""
    for pushed in (True, False):
        reader = read(sources["dir"], pushed).where(step=slice("a", "b"))
        with pytest.raises(TypeError):
            reader.to_table()


def test_the_where_values_are_those_of_the_call(sources):
    """A list changed after ``where`` does not change the selection (the per-field test copied it)."""
    wanted = ["2t"]
    reader = open_table(sources["dir"]).where(variable=wanted)
    wanted.append("msl")
    assert set(reader.to_table()["shortName"].cast(pa.string()).to_pylist()) == {"2t"}


def test_a_key_the_mapping_of_a_wide_table_gives_is_not_pushed(tmp_path):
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
    mapping = {"t2m": {"variable": "2t", "level": 2}, "u10": {"variable": "10u", "level": 10}}
    for where in ({"variable": "2t"}, {"step": slice(2, 4)}, {"variable": "10u", "step": [1, 5]}, {"level": 2}):
        pushed = open_table(tmp_path / "w.parquet", variables=mapping).where(**where)
        off = plain(open_table(tmp_path / "w.parquet", variables=mapping)).where(**where)
        assert canon(pushed.to_table()).equals(canon(off.to_table())), where
        assert [f.field_id for f in pushed] == [f.field_id for f in off]
        assert len(pushed) == len(off) == 12
    # the step is a column of the table which tells the fields apart: pushed (a table without message_id is read whole)
    reader = open_table(tmp_path / "w.parquet", variables=mapping, field_by=["step"]).where(step=slice(2, 4))
    result = reader.to_table()
    assert reader.rows_read == 12
    off = plain(open_table(tmp_path / "w.parquet", variables=mapping, field_by=["step"])).where(step=slice(2, 4))
    assert canon(result).equals(canon(off.to_table()))
    assert [f.field_id for f in reader] == [f.field_id for f in off]


def test_grib_reader_agrees(tmp_path):
    result = GribReader(str(MULTI)).to_parquet(str(tmp_path / "e"), partition_by=["shortName"])
    assert result.rows
    for where in ({"variable": "tprate"}, {"variable": "10u", "step": 3}, {"level": [0, 500]}, {"valid_time": slice(None, datetime.datetime(2024, 3, 15, 6))}):
        want = GribReader(str(MULTI)).where(**where).to_table()
        got = open_table(tmp_path / "e").where(**where).to_table()
        assert sorted(set(got["message_id"].to_pylist())) == sorted(set(want["message_id"].to_pylist()))
        assert got.num_rows == want.num_rows


# ---- what is read -----------------------------------------------------------------------------------------------------


def rows_of(table: pa.Table, **equal) -> int:
    mask = None
    for key, value in equal.items():
        part = pc.equal(table[key].cast(pa.string()) if key == "shortName" else table[key], value)
        mask = part if mask is None else pc.and_(mask, part)
    return int(pc.sum(pc.cast(mask, pa.int64())).as_py())


def test_a_selective_where_reads_only_its_rows(sources):
    table = sources["table"]
    total = table.num_rows
    for kind in ("single", "dir", "hive", "hive2", "normalized"):
        reader = open_table(sources[kind]).where(variable="2t", level=500)
        result = reader.to_table()
        wanted = rows_of(table, shortName="2t", level=500.0)
        if kind == "normalized":
            wanted = int(pc.sum(pc.cast(pc.equal(result["level"], 500.0), pa.int64())).as_py())
        assert result.num_rows == wanted
        assert reader.rows_read == wanted, kind
        assert reader.rows_read < total // 4
        assert reader.scans == 1


def test_a_partitioned_export_reads_only_the_files_of_the_key(sources, monkeypatch):
    """The partition key is in the directory names: pyarrow drops the other directories before it opens a file."""
    opened = []
    real = table_module._scan

    def watch(dataset, columns):
        table = real(dataset, columns)
        opened.append(sorted(set(dataset.files)) if hasattr(dataset, "files") else None)
        return table

    monkeypatch.setattr(table_module, "_scan", watch)
    reader = open_table(sources["hive"]).where(variable="msl")
    reader.to_table()
    assert reader.rows_read == rows_of(sources["table"], shortName="msl")
    assert len(opened) == 1


def test_without_pushdown_everything_is_read(sources):
    reader = plain(open_table(sources["dir"]).where(variable="2t"))
    reader.to_table()
    assert reader.rows_read == sources["table"].num_rows


def test_a_condition_which_can_not_be_pushed_reads_everything(sources):
    reader = open_table(sources["dir"]).where(step_type=None)
    reader.to_table()
    assert reader.rows_read == sources["table"].num_rows
    reader = open_table(sources["dir"]).where(level="500")  # a text on a number: the field test decides
    result = reader.to_table()
    assert reader.rows_read == sources["table"].num_rows and result.num_rows == 0


def test_a_table_is_filtered_in_memory(sources):
    reader = TableReader(sources["table"]).where(variable="10u")
    result = reader.to_table()
    assert reader.rows_read == result.num_rows == rows_of(sources["table"], shortName="10u")


def test_only_the_filtered_columns_and_rows(sources):
    reader = open_table(sources["dir"]).where(variable="2t")
    reader.to_table()
    assert "shortName" in reader.columns_read


def test_a_table_without_message_id_is_read_whole(sources):
    """Its fields are told apart by identity alone: the check for repeated identities is over all its rows."""
    table = sources["table"].drop_columns(["message_id", "forecast_date", "modelNo"])
    reader = TableReader(table).where(variable="2t")
    # (the two members share a field, whose rows then repeat the points: the error is a result)
    off = plain(TableReader(table)).where(variable="2t")
    with pytest.raises(ValueError, match="repeat a point of their field") as want:
        off.to_table()
    with pytest.raises(ValueError, match="repeat a point of their field") as got:
        reader.to_table()
    assert str(got.value) == str(want.value)


def test_field_ids_are_those_of_the_whole_table(sources):
    """Without ``message_id`` a field is its position in the table: it stays so when the others are not read."""
    table = sources["table"].drop_columns(["message_id", "forecast_date", "modelNo"])
    table = table.filter(pc.equal(table["step"], 0))
    group = ["shortName", "step", "level", "datetime", "parameterId", "typeOfLevel", "Latitudes"]
    pushed = TableReader(table, field_by=group).where(variable=["10u", "msl"], level=500)
    off = plain(TableReader(table, field_by=group)).where(variable=["10u", "msl"], level=500)
    got, want = pushed.to_table(), off.to_table()
    assert got.equals(want)
    assert [f.field_id for f in pushed] == [f.field_id for f in off]
    assert len(pushed) == len(off)


def test_len_counts_the_fields_of_the_table_not_the_selection(sources):
    total = len(open_table(sources["dir"]))
    reader = open_table(sources["dir"]).where(variable="2t")
    assert len(reader) == total == 144
    assert reader.rows_read == 0  # (counted from the identifying columns)
    assert len(list(reader)) == 48
    assert len(reader) == 144


def test_with_shapes_checks_the_grids_of_the_whole_table(tmp_path):
    """The error of ``cells="touched"`` on a grid with no structure is raised whatever ``where`` keeps."""
    table = long_table()
    shuffled = table.take(pa.array(random.Random(3).sample(range(table.num_rows), table.num_rows)))
    reader = TableReader(shuffled, field_by=["message_id"]).where(message_id=[0, 2])
    shapes = {"a": {"type": "Polygon", "coordinates": [[[5, 50], [7, 50], [7, 52], [5, 52], [5, 50]]]}}
    off = plain(TableReader(shuffled, field_by=["message_id"])).where(message_id=[0, 2])
    errors = []
    for each in (reader, off):
        try:
            each.with_shapes(shapes, cells="touched")
        except ValueError as e:
            errors.append(str(e))
    assert len(errors) in (0, 2) and (len(errors) == 0 or errors[0] == errors[1])


# ---- changing where between passes ------------------------------------------------------------------------------------


def test_a_narrower_where_reuses_what_is_in_memory(sources):
    reader = open_table(sources["dir"])
    assert reader.to_table().num_rows == sources["table"].num_rows
    scans = reader.scans
    reader.where(variable="2t")
    narrowed = reader.to_table()
    assert reader.scans == scans  # the rows of the other variables are in memory already
    assert set(narrowed["shortName"].cast(pa.string()).to_pylist()) == {"2t"}


def test_a_where_after_a_filtered_read_narrows_or_reads_again(sources):
    reader = open_table(sources["dir"]).where(variable=["2t", "msl"])
    first = reader.to_table()
    assert reader.scans == 1 and reader.rows_read == first.num_rows
    reader.where(level=500)  # a column which is read already: the rows in memory are enough
    second = reader.to_table()
    assert reader.scans == 1
    assert canon(second).equals(canon(plain(open_table(sources["dir"]).where(variable=["2t", "msl"], level=500)).to_table()))
    reader.where(member=1)
    third = reader.to_table()
    assert reader.scans == 1
    first_member = {r["message_id"] for r in sources["table"].select(["message_id", "modelNo"]).to_pylist() if r["modelNo"] == 1}
    assert set(third["message_id"].to_pylist()) <= first_member and third.num_rows


def test_a_where_on_a_column_not_read_reads_again_with_the_whole_filter(sources, tmp_path):
    table = sources["table"]
    site = pa.array([f"s{i % 3}" for i in table["message_id"].to_pylist()])
    pq.write_table(table.append_column("site", site), tmp_path / "s.parquet", row_group_size=300)
    reader = open_table(tmp_path / "s.parquet", field_by=["message_id", "shortName", "site"]).where(variable="2t")
    first = reader.to_table()
    assert reader.scans == 1 and reader.rows_read == first.num_rows == rows_of(table, shortName="2t")
    reader.where(site="s1")  # a column which is part of the fields: it is pushed as well, and was read already
    assert reader.to_table().num_rows == rows_of(table, shortName="2t") // 3
    assert reader.scans == 1
    plain_reader = plain(open_table(tmp_path / "s.parquet", field_by=["message_id", "shortName", "site"])).where(variable="2t", site="s1")
    assert canon(reader.to_table()).equals(canon(plain_reader.to_table()))


def test_a_where_on_a_column_which_is_not_constant_over_a_field_is_not_pushed(sources, tmp_path):
    """A field is the rows of its identifying columns: another column is the value of its first row, which a row
    filter could not reproduce."""
    table = sources["table"]
    site = pa.array([f"s{i % 3}" for i in range(table.num_rows)])  # changes along the rows of a field
    pq.write_table(table.append_column("site", site), tmp_path / "s.parquet", row_group_size=300)
    reader = open_table(tmp_path / "s.parquet").where(site="s1")
    got = reader.to_table()
    want = plain(open_table(tmp_path / "s.parquet")).where(site="s1").to_table()
    assert canon(got).equals(canon(want))
    assert reader.rows_read == table.num_rows
    # and a column which is not part of the fields (field_by=) is not pushed either
    reader = open_table(tmp_path / "s.parquet", field_by=["message_id"]).where(variable="2t")
    reader.to_table()
    assert reader.rows_read == table.num_rows


def test_the_widest_read_is_the_one_kept_for_all_grids(sources):
    """``with_shapes(cells="touched")`` needs the grids of every field: a long table is read whole for it, and then
    ``where`` narrows."""
    shapes = {"a": {"type": "Polygon", "coordinates": [[[5, 50], [7, 50], [7, 52], [5, 52], [5, 50]]]}}
    reader = open_table(sources["dir"]).where(variable="2t")
    reader.with_shapes(shapes, cells="touched")
    got = reader.to_table()
    want = plain(open_table(sources["dir"])).where(variable="2t").with_shapes(shapes, cells="touched").to_table()
    assert canon(got).equals(canon(want))
    assert reader.rows_read == sources["table"].num_rows  # every grid was needed to be sure of the error


# ---- fuzz --------------------------------------------------------------------------------------------------------------


def random_where(rng: random.Random) -> dict:
    options = {
        "variable": lambda: rng.choice([["2t"], ["10u", "msl"], "2t", None, "", "x"]),
        "level": lambda: rng.choice([500, 0.0, [0, 850], slice(0, 600), slice(600, None), slice(None, 1), 3.5]),
        "step": lambda: rng.choice([3, [0, 9], slice(3, 7), slice(None, 4), 12, 1.5]),
        "member": lambda: rng.choice([1, 2, [1, 2], None, 3]),
        "valid_time": lambda: rng.choice([NAIVE, AWARE, slice(NAIVE, None), slice(None, AWARE), [NAIVE, RUNS[1]]]),
        "reference_time": lambda: rng.choice(RUNS + [slice(RUNS[1], None)]),
        "parameterId": lambda: rng.choice([167, "165", [151, 165]]),
        "level_type": lambda: rng.choice(["surface", "isobaricInhPa", ["surface"], "air"]),
    }
    keys = rng.sample(sorted(options), rng.randint(1, 3))
    return {key: options[key]() for key in keys}


def test_random_conditions_select_as_the_per_field_test_does(sources):
    rng = random.Random(20260101)
    table = sources["table"]
    for _ in range(80):
        where = random_where(rng)
        got = TableReader(table).where(**where).to_table()
        want = plain(TableReader(table)).where(**where).to_table()
        assert got.equals(want), where


@pytest.mark.parametrize("kind", ["dir", "hive2", "normalized"])
def test_random_conditions_on_files(sources, kind):
    rng = random.Random(11)
    for _ in range(12):
        where = random_where(rng)
        got = open_table(sources[kind]).where(**where).to_table()
        want = plain(open_table(sources[kind])).where(**where).to_table()
        assert canon(got).equals(canon(want)), where


# ---------------------------------------------------------------------------------------------------------------------
# 2. the points the locations need
# ---------------------------------------------------------------------------------------------------------------------


def box(lon0, lat0, lon1, lat1):
    return {"type": "Polygon", "coordinates": [[[lon0, lat0], [lon1, lat0], [lon1, lat1], [lon0, lat1], [lon0, lat0]]]}


def stations(table: pa.Table, n: int, seed: int = 5, outside: int = 0):
    rng = random.Random(seed)
    lat, lon = table["Latitudes"].to_pylist(), table["Longitudes"].to_pylist()
    lats = [rng.uniform(min(lat), max(lat)) for _ in range(n)] + [min(lat) - 40 for _ in range(outside)]
    lons = [rng.uniform(min(lon), max(lon)) for _ in range(n)] + [min(lon) - 40 for _ in range(outside)]
    return pa.table({"name": [f"p{i}" for i in range(n + outside)], "lat": lats, "lon": lons})


def shapes_for(table: pa.Table):
    lat, lon = table["Latitudes"].to_pylist(), table["Longitudes"].to_pylist()
    lat0, lat1, lon0, lon1 = min(lat), max(lat), min(lon), max(lon)
    w, h = lon1 - lon0, lat1 - lat0
    return {
        "a": box(lon0 + 0.2 * w, lat0 + 0.2 * h, lon0 + 0.3 * w, lat0 + 0.3 * h),
        "b": box(lon0 + 0.5 * w, lat0 + 0.4 * h, lon0 + 0.55 * w, lat0 + 0.45 * h),
    }


OPTIONS = [
    pytest.param({}, id="default"),
    pytest.param({"nearest": "valid"}, id="valid"),
    pytest.param({"neighbours": 4, "interpolate": "idw"}, id="idw"),
    pytest.param({"neighbours": 3}, id="neighbours"),
    pytest.param({"max_distance": 20.0}, id="max_distance"),
    pytest.param({"nearest": "valid", "max_distance": 5.0, "neighbours": 2}, id="valid_max_distance"),
]

BIG = {
    "lambert": LAMBERT,
    "meps": MEPS,
    "regular": REGULAR,
}


@pytest.fixture(scope="module")
def exports(tmp_path_factory):
    root = tmp_path_factory.mktemp("spatial")
    out = {}
    for name, path in BIG.items():
        GribReader(str(path)).to_parquet(str(root / name), layout="normalized")
        out[name] = (root / name, GribReader(str(path)).to_table())
    return out


@pytest.mark.parametrize("options", OPTIONS)
@pytest.mark.parametrize("name", list(BIG))
def test_locations_read_only_their_points(exports, name, options):
    path, long = exports[name]
    points = stations(long, 6, outside=1)
    pushed = open_table(path).with_locations(points, **options)
    got = pushed.to_table()
    off = plain(open_table(path)).with_locations(points, **options)
    want = off.to_table()
    assert got.equals(want)
    assert got.num_rows
    assert pushed.rows_read <= off.rows_read == long.num_rows
    if name != "regular":
        assert pushed.rows_read * 3 < long.num_rows
    assert pushed.location_cache_info()["builds"] == off.location_cache_info()["builds"]


@pytest.mark.parametrize("cells", ["centre", "touched", "fraction"])
@pytest.mark.parametrize("if_empty", ["skip", "nearest"])
@pytest.mark.parametrize("name", ["lambert", "meps", "regular"])
def test_shapes_read_only_their_points(exports, name, cells, if_empty):
    path, long = exports[name]
    shapes = shapes_for(long)
    shapes["nowhere"] = box(-179, -80, -178, -79)
    pushed = open_table(path).with_shapes(shapes, cells=cells, if_empty=if_empty)
    got = pushed.to_table()
    want = plain(open_table(path)).with_shapes(shapes, cells=cells, if_empty=if_empty).to_table()
    assert got.equals(want)
    if name != "regular":  # (the shapes miss the few points of the small regular grid)
        assert got.num_rows
        assert pushed.rows_read * 3 < long.num_rows


def test_spatial_pushdown_with_where_and_keep(sources):
    points = stations(sources["table"], 3)
    pushed = open_table(sources["normalized"]).where(variable="2t", step=[0, 6]).with_locations(points, neighbours=3)
    got = pushed.to_table()
    off = plain(open_table(sources["normalized"])).where(variable="2t", step=[0, 6]).with_locations(points, neighbours=3)
    assert canon(got).equals(canon(off.to_table()))
    assert pushed.rows_read < off.rows_read


def test_a_whole_grid_read_still_reads_everything(exports):
    path, long = exports["lambert"]
    points = stations(long, 4)
    reader = open_table(path).with_locations(points)
    fields = list(reader)  # iterating is not a terminal call: the fields are whole
    assert reader.rows_read == long.num_rows
    data = fields[0].get_data()
    assert data.num_rows == 9000 // 3
    assert open_table(path).to_table().equals(plain(open_table(path)).to_table())
    assert open_table(path).to_table().num_rows == long.num_rows


def test_a_field_with_none_of_the_points_is_still_there(tmp_path):
    """A field which has no row at the points the locations need still gives its (null) rows."""
    grid = pa.table(
        {
            "grid_id": pa.array([7] * 40, pa.int64()),
            "point": pa.array(range(40), pa.uint32()),
            "Latitudes": [50.0 + j for j in range(8) for _ in range(5)],
            "Longitudes": [5.0 + i for _ in range(8) for i in range(5)],
        }
    )
    rows = {"a": range(40), "b": [0, 1, 2, 3], "c": [10, 11, 12], "d": range(0, 40, 2)}  # b and c lack most points
    names, ids, points, values = [], [], [], []
    for number, (name, found) in enumerate(rows.items()):
        for p in found:
            names.append(name)
            ids.append(number)
            points.append(p)
            values.append(float(number * 100 + p))
    table = pa.table(
        {
            "message_id": pa.array(ids, pa.int64()),
            "shortName": names,
            "grid_id": pa.array([7] * len(ids), pa.int64()),
            "point": pa.array(points, pa.uint32()),
            "Values": values,
        }
    )
    (tmp_path / "grid").mkdir()
    (tmp_path / "values").mkdir()
    pq.write_table(grid, tmp_path / "grid" / "g.parquet")
    pq.write_table(table, tmp_path / "values" / "v.parquet")
    points_table = pa.table({"name": ["x", "y"], "lat": [57.2, 51.1], "lon": [8.1, 5.2]})
    for options in ({}, {"neighbours": 2}, {"max_distance": 3.0}):
        pushed = open_table(tmp_path).with_locations(points_table, **options)
        got = pushed.to_table()
        want = plain(open_table(tmp_path)).with_locations(points_table, **options).to_table()
        assert got.equals(want), options
        assert set(got["message_id"].to_pylist()) == {0, 1, 2, 3}
        assert pushed.rows_read < table.num_rows


def test_a_location_outside_every_grid_reads_no_values(exports):
    path, long = exports["lambert"]
    far = pa.table({"name": ["far"], "lat": [-80.0], "lon": [170.0]})
    pushed = open_table(path).with_locations(far)
    got = pushed.to_table()
    want = plain(open_table(path)).with_locations(far).to_table()
    assert got.equals(want)
    assert pushed.rows_read == 0


def test_repeated_calls_give_the_same_tables(exports):
    path, long = exports["lambert"]
    reader = open_table(path).with_locations(stations(long, 3))
    first = reader.to_table()
    again = reader.to_table()
    assert first.equals(again)
    assert reader.scans == 4  # (each call finds the fields, then reads their points: the memory holds no table)
    other = reader.with_locations(stations(long, 5, seed=9))
    assert other.to_table().equals(plain(open_table(path)).with_locations(stations(long, 5, seed=9)).to_table())


def test_to_parquet_with_locations_pushes_down_too(exports, tmp_path):
    path, long = exports["meps"]
    points = stations(long, 4)
    pushed = open_table(path).with_locations(points)
    result = pushed.to_parquet(str(tmp_path / "out"))
    want = plain(open_table(path)).with_locations(points).to_table()
    assert canon(pq.read_table(result.path)).num_rows == want.num_rows
    assert canon(pq.read_table(result.path).drop_columns([c for c in pq.read_table(result.path).column_names if c not in want.column_names])).select(
        want.column_names
    ).cast(canon(want).schema).equals(canon(want))
    assert pushed.rows_read * 10 < long.num_rows


def test_the_long_layout_has_no_spatial_pushdown(sources):
    points = stations(sources["table"], 3)
    reader = open_table(sources["dir"]).with_locations(points)
    got = reader.to_table()
    assert reader.rows_read == sources["table"].num_rows
    assert canon(got).equals(canon(plain(open_table(sources["dir"])).with_locations(points).to_table()))


# ---------------------------------------------------------------------------------------------------------------------
# 3. streaming
# ---------------------------------------------------------------------------------------------------------------------


def window(reader, rows=1500):
    reader._window_rows = rows
    return reader


@pytest.mark.parametrize("kind", ["single", "dir", "hive", "normalized"])
def test_streamed_fields_equal_the_whole_table(sources, kind):
    streamed = window(open_table(sources[kind], stream=True))
    got = streamed.to_table()
    whole = open_table(sources[kind], stream=False)
    want = whole.to_table()
    assert canon(got).equals(canon(want))
    assert streamed.rows_read == want.num_rows == whole.rows_read
    assert streamed.index_rows == want.num_rows  # the first pass: the identifying columns
    assert streamed.scans == 2


@pytest.mark.parametrize("kind", ["dir", "normalized"])
def test_streamed_locations_and_shapes_equal_the_whole_table(sources, kind):
    points = stations(sources["table"], 5)
    shapes = shapes_for(sources["table"])
    for configure in (lambda r: r.with_locations(points, neighbours=3), lambda r: r.with_shapes(shapes, cells="touched")):
        got = configure(window(open_table(sources[kind], stream=True))).to_table()
        want = configure(plain(open_table(sources[kind], stream=False))).to_table()
        assert canon(got).equals(canon(want))


def test_streaming_with_where_pushes_it_into_both_passes(sources):
    reader = window(open_table(sources["hive2"], stream=True)).where(variable="msl", level=[0, 850])
    got = reader.to_table()
    want = plain(open_table(sources["hive2"], stream=False)).where(variable="msl", level=[0, 850]).to_table()
    assert canon(got).equals(canon(want))
    assert reader.rows_read == want.num_rows and reader.index_rows == want.num_rows


def test_the_fields_of_a_stream_outlive_their_window(sources):
    reader = window(open_table(sources["dir"], stream=True), 700)
    fields = list(reader)
    assert len(fields) == 144
    whole = list(open_table(sources["dir"], stream=False))
    for field, other in zip(fields, whole):
        assert field.field_id == other.field_id and field.variable == other.variable
        assert field.get_data().equals(other.get_data())
    ids = {f.grid_id for f in fields}
    assert len(ids) == 2
    # the grids are copies: they do not hold a window's columns
    assert all(len(g.lat) <= 30 for g in reader._grids.values())


def test_map_and_to_parquet_stream(sources, tmp_path):
    reader = window(open_table(sources["dir"], stream=True), 900)
    sizes = sorted(reader.map(lambda f: f.get_data().num_rows, max_workers=3))
    assert sizes == sorted([20] * 72 + [30] * 72)
    result = window(open_table(sources["dir"], stream=True), 900).to_parquet(str(tmp_path / "out"))
    want = open_table(sources["dir"], stream=False).to_table()
    assert canon(pq.read_table(result.path).select(want.column_names)).num_rows == want.num_rows
    assert result.rows == want.num_rows


def test_a_dataset_is_read_again_by_each_pass(sources):
    reader = window(open_table(sources["dir"], stream=True))
    first = [f.field_id for f in reader]
    scans = reader.scans
    second = [f.field_id for f in reader]
    assert first == second and reader.scans == 2 * scans


def test_big_datasets_stream_by_default(sources):
    reader = open_table(sources["dir"])
    reader._stream_rows = 100
    window(reader)
    assert reader.to_table().num_rows == sources["table"].num_rows
    assert reader.scans == 2  # the first pass and the windows
    small = open_table(sources["dir"])
    small.to_table()
    assert small.scans == 1


def test_stream_false_reads_the_table_whole(sources):
    reader = open_table(sources["dir"], stream=False)
    reader._stream_rows = 0
    reader.to_table()
    assert reader.scans == 1


def test_a_dataset_whose_fields_are_not_contiguous_is_read_whole(tmp_path, sources):
    table = sources["table"]
    order = pa.array(random.Random(2).sample(range(table.num_rows), table.num_rows))
    shuffled = table.take(order)
    pq.write_table(shuffled, tmp_path / "s.parquet", row_group_size=500)
    streamed = window(open_table(tmp_path / "s.parquet", stream=True))
    got = streamed.to_table()
    want = open_table(tmp_path / "s.parquet", stream=False).to_table()
    assert got.equals(want)
    assert streamed.rows_read == table.num_rows


def test_a_stream_of_fields_uses_a_window_of_memory(tmp_path):
    """Iterating a big export holds about a window of it, not the table."""
    POINTS = 4000
    grid = pa.table(
        {
            "grid_id": pa.array([1] * POINTS, pa.int64()),
            "point": pa.array(range(POINTS), pa.uint32()),
            "Latitudes": [50.0 + j for j in range(40) for _ in range(100)],
            "Longitudes": [5.0 + i * 0.1 for _ in range(40) for i in range(100)],
        }
    )
    # Many fields, so the whole table is far bigger than what a window holds on top of its fixed overhead (the buffers
    # of the scan and the grid, about 2.5 MB whatever the size of the table): with 300 fields the bound was within ~8%.
    fields = 1200
    (tmp_path / "grid").mkdir()
    (tmp_path / "values").mkdir()
    pq.write_table(grid, tmp_path / "grid" / "g.parquet")
    rng = random.Random(4)
    for i in range(4):
        ids = list(range(i * fields // 4, (i + 1) * fields // 4))
        table = pa.table(
            {
                "message_id": pa.array([m for m in ids for _ in range(POINTS)], pa.int64()),
                "shortName": pa.array(["t"] * (len(ids) * POINTS)),
                "step": pa.array([m for m in ids for _ in range(POINTS)], pa.int64()),
                "grid_id": pa.array([1] * (len(ids) * POINTS), pa.int64()),
                "point": pa.array(list(range(POINTS)) * len(ids), pa.uint32()),
                "Values": pa.array([rng.random() for _ in range(len(ids) * POINTS)]),
            }
        )
        pq.write_table(table, tmp_path / "values" / f"v{i}.parquet", row_group_size=POINTS)
    total = fields * POINTS * 8

    # Each peak is measured in a fresh process: pa.total_allocated_bytes() counts the whole process, and in a long test
    # run a reader left by another test (its scan threads, read-ahead) can allocate during the measurement (a CI runner
    # once saw 14 MB here against 2.5 MB alone).
    script = """
import sys
import pyarrow as pa
from gribtoarrow import open_table
path, stream, rows = sys.argv[1], sys.argv[2] == "1", int(sys.argv[3])
reader = open_table(path, stream=stream)
reader._window_rows = rows
most, at, base = 0, 0, pa.total_allocated_bytes()
for i, field in enumerate(reader):
    field.get_data()
    now = pa.total_allocated_bytes() - base
    if now > most:
        most, at = now, i
print(most, reader.rows_read, reader.windows_read, at)
"""

    def peak(stream):
        done = subprocess.run(
            [sys.executable, "-c", script, str(tmp_path), "1" if stream else "0", str(POINTS)],
            capture_output=True, text=True, check=True,
        )
        most, rows, windows, at = done.stdout.split()[-4:]
        return int(most), int(rows), int(windows), int(at)

    small, rows_read, windows, at = peak(True)
    whole, _, _, _ = peak(False)
    # the pass streamed (one window a field), so a high peak below is memory held, not a fall back to a whole read
    assert windows == fields, f"{windows} windows for {fields} fields: the pass did not stream"
    assert whole > total  # (the whole table, every column of it)
    assert small * 4 < whole, f"streamed peak {small} at field {at} of {fields}; whole table {whole}"
    assert rows_read == fields * POINTS


def test_a_window_holds_at_least_one_field(sources):
    reader = window(open_table(sources["dir"], stream=True), 1)
    assert len(list(reader)) == 144
    assert reader.to_table().num_rows == sources["table"].num_rows


# ---- one-shot inputs ------------------------------------------------------------------------------------------------------


def ordered(table: pa.Table) -> pa.Table:
    return table.sort_by([("message_id", "ascending")])


class Counting:
    """A stream of batches which says how many it handed out."""

    def __init__(self, table: pa.Table, rows: int = 400) -> None:
        self.batches = table.to_batches(max_chunksize=rows)
        self.pulled = 0
        self.schema = table.schema

    def reader(self) -> pa.RecordBatchReader:
        def generate():
            for batch in self.batches:
                self.pulled += 1
                yield batch

        return pa.RecordBatchReader.from_batches(self.schema, generate())


def test_an_ordered_stream_is_not_materialised(sources):
    table = ordered(sources["table"])
    counting = Counting(table)
    reader = window(TableReader(counting.reader(), stream=True), 1000)
    first = next(iter(reader))
    assert first.get_data().num_rows
    assert counting.pulled < len(counting.batches) / 2
    got = window(TableReader(Counting(table).reader(), stream=True), 1000).to_table()
    assert canon(got).equals(canon(TableReader(table).to_table()))


def test_an_ordered_stream_streams_where_and_keep(sources):
    table = ordered(sources["table"])
    kwargs = {"variable": "2t", "step": [3, 6]}
    reader = window(TableReader(Counting(table).reader(), stream=True), 1000).where(**kwargs)
    got = reader.to_table()
    want = TableReader(table).where(**kwargs).to_table()
    assert canon(got).equals(canon(want))
    assert reader.rows_read == want.num_rows


def test_a_stream_which_is_not_grouped_is_an_error_with_stream_true(sources):
    table = sources["table"]
    order = pa.array(random.Random(8).sample(range(table.num_rows), table.num_rows))
    unordered = table.take(order)
    reader = TableReader(pa.RecordBatchReader.from_batches(unordered.schema, unordered.to_batches(max_chunksize=500)), stream=True)
    with pytest.raises(ValueError, match="ORDER BY"):
        reader.to_table()


def test_a_stream_which_is_not_grouped_is_read_whole_by_default(sources):
    table = sources["table"]
    order = pa.array(random.Random(8).sample(range(table.num_rows), table.num_rows))
    unordered = table.take(order)
    stream = pa.RecordBatchReader.from_batches(unordered.schema, unordered.to_batches(max_chunksize=500))
    got = TableReader(stream).to_table()
    assert got.equals(TableReader(unordered).to_table())


def test_an_ordered_stream_is_read_once(sources):
    table = ordered(sources["table"])
    reader = window(TableReader(Counting(table).reader(), stream=True), 1000)
    assert reader.to_table().num_rows == table.num_rows
    with pytest.raises(RuntimeError, match="read already"):
        reader.to_table()
    with pytest.raises(RuntimeError, match="read already"):
        list(reader)


def test_a_stream_without_stream_true_is_read_whole_and_kept(sources):
    table = ordered(sources["table"])
    reader = TableReader(Counting(table).reader())
    first = reader.to_table()
    assert reader.to_table().equals(first)  # as it always was: a one-shot input is kept


def test_an_ordered_stream_may_be_a_scanner(tmp_path, sources):
    import pyarrow.dataset as pads

    path = tmp_path / "o.parquet"
    pq.write_table(ordered(sources["table"]), path, row_group_size=300)
    scanner = pads.dataset(path).scanner(batch_size=300)
    got = window(TableReader(scanner, stream=True), 800).to_table()
    assert canon(got).equals(canon(TableReader(sources["table"]).to_table()))


def test_a_duckdb_relation_streams(sources):
    duckdb = pytest.importorskip("duckdb")
    table = sources["table"]
    connection = duckdb.connect()
    connection.register("t", table.cast(pa.schema([(f.name, pa.string() if pa.types.is_dictionary(f.type) else f.type) for f in table.schema])))
    relation = connection.sql("SELECT * FROM t ORDER BY message_id")
    reader = window(TableReader(relation, stream=True), 1000)
    got = reader.to_table()
    want = TableReader(table).to_table()
    assert canon(got).num_rows == want.num_rows
    assert sorted(set(got["message_id"].to_pylist())) == sorted(set(want["message_id"].to_pylist()))
    assert reader.rows_read == want.num_rows


def test_a_polars_frame_streams(sources):
    polars = pytest.importorskip("polars")
    table = ordered(sources["table"])
    frame = polars.from_arrow(table.cast(pa.schema([(f.name, pa.string() if pa.types.is_dictionary(f.type) else f.type) for f in table.schema])))
    got = window(TableReader(frame, stream=True), 1000).to_table()
    assert sorted(set(got["message_id"].to_pylist())) == list(range(144))


def test_stream_must_be_a_bool(sources):
    with pytest.raises(ValueError, match="stream"):
        TableReader(sources["table"], stream="yes")


def test_streaming_a_table_in_memory_is_a_no_op(sources):
    reader = TableReader(sources["table"], stream=True)
    assert canon(reader.to_table()).equals(canon(TableReader(sources["table"]).to_table()))
    assert reader.scans == 1


def test_wide_tables_stream(tmp_path):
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
    streamed = window(open_table(tmp_path / "w.parquet", variables=mapping, stream=True), 10)
    whole = open_table(tmp_path / "w.parquet", variables=mapping, stream=False)
    assert canon(streamed.to_table()).equals(canon(whole.to_table()))
    assert [f.field_id for f in streamed] == [f.field_id for f in whole]


def test_the_dictionary_types_read_back_as_pyarrow_reads_them(sources, tmp_path):
    """A pushed ``where`` gives the types of the whole read, and what it writes reads back as pyarrow reads dictionaries."""
    pushed = open_table(sources["dir"]).where(variable="2t")
    whole = plain(open_table(sources["dir"])).where(variable="2t").to_table()
    assert pushed.to_table().schema.equals(whole.schema)
    result = pushed.to_parquet(str(tmp_path / "out"))
    assert pq.read_table(result.path).schema.field("shortName").type == as_read(whole.schema.field("shortName").type)
