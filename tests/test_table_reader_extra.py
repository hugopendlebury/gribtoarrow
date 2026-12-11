"""More tests of ``TableReader`` (issue #43, phase 2): the directory round trip, a multi-grid file against its GRIB
messages, ``where`` against ``GribReader``, the settings of #53, re-reading, and the errors of bad inputs.

The parity with GribReader on the grid values is in ``test_table_reader.py``; this file checks what is around it.
"""

from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as pads
import pytest

import gribtoarrow
from gribtoarrow import GribReader, TableReader, _settings

HERE = Path(__file__).resolve().parent
MULTI = HERE / "multi_version_multi_grids.grib"  # 12 messages: 10u and tprate, on two grids
MIXED = HERE / "lambert_mixed_regular.grib"  # two regular grids and two curvilinear ones
LAMBERT = HERE / "lambert_small.grib2"


@pytest.fixture(autouse=True)
def clean_settings():
    _settings.reset_defaults()
    yield
    _settings.reset_defaults()


@pytest.fixture(scope="module")
def multi():
    """The 12 messages of MULTI as one long table, and the messages themselves."""
    reader = GribReader(str(MULTI))
    return reader.to_table(), list(GribReader(str(MULTI)))


def locations(n=20):
    return pa.table(
        {
            "name": [f"p{i}" for i in range(n)],
            "lat": [45.0 + 0.7 * i for i in range(n)],
            "lon": [-2.0 + 0.9 * i for i in range(n)],
        }
    )


def canonical(table: pa.Table) -> pa.Table:
    """The rows in a fixed order, dictionary columns as their values: the files of a directory may be listed in another
    order than the table they came from (Linux), which changes the order of the fields and so the order of the entries
    of a dictionary (``shortName``) but not the values. ``Table.equals`` compares dictionaries entry by entry."""
    names = ("message_id", "name", "Latitudes", "Longitudes", "latitude", "longitude")
    table = table.sort_by([(name, "ascending") for name in names if name in table.column_names])
    return pa.table(
        [c.cast(c.type.value_type) if pa.types.is_dictionary(c.type) else c for c in table.columns],
        names=table.column_names,
    )


# the columns the table can not know: modelNo and forecast_date (GRIB has them), distance (on the radius of the table)
TABLE_ONLY = ("modelNo", "forecast_date", "distance")


def like_grib(table: pa.Table, expected: pa.Table) -> None:
    """``table`` (from a table) holds what GribReader gives, in the same rows and columns, but for TABLE_ONLY, whose
    distances differ in the last digits (the radius of the file differs from the default of the table)."""
    assert table.schema.names == expected.schema.names
    assert table.num_rows == expected.num_rows > 0
    for name in table.column_names:
        if name in TABLE_ONLY:
            continue
        assert table[name].equals(expected[name]), name
    diff = pc.max(pc.abs(pc.subtract(table["distance"], expected["distance"]))).as_py()
    assert diff is None or diff < 0.05


# ---- the directory round trip -----------------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def exported(tmp_path_factory):
    """MULTI written by ``to_parquet`` (a directory of files), and the same table in memory."""
    directory = tmp_path_factory.mktemp("export") / "plain"
    result = GribReader(str(MULTI)).to_parquet(str(directory))
    assert result.messages == 12
    return directory


def test_directory_round_trip_has_the_same_fields(exported, multi):
    table, messages = multi
    reader = TableReader(exported)
    assert len(reader) == len(messages) == 12
    assert canonical(reader.to_table()).equals(canonical(table))
    # the fields of the directory come in the order of its files: match them by their message id
    by_id = {f.field_id: f for f in reader}
    assert sorted(by_id) == list(range(12))
    for message in messages:
        field = by_id[message.get_grib_message_id()]
        assert field.variable == message.variable
        assert field.valid_time == message.valid_time


def test_directory_with_locations_equals_the_memory_table(exported, multi):
    table, _ = multi
    locs = locations()
    expected = TableReader(table).with_locations(locs, neighbours=2).to_table()
    # radius=: the export records each message's earth radius (MULTI is on two), the memory table has none (6371.229)
    result = TableReader(exported, radius=6371.229).with_locations(locs, neighbours=2).to_table()
    assert result.num_rows == expected.num_rows > 0
    assert result.schema.equals(expected.schema)
    # (the export has the run and member of GRIB in forecast_date / modelNo: the valid time and null in the memory table)
    drop = ["forecast_date", "modelNo"]
    assert canonical(result.drop_columns(drop)).equals(canonical(expected.drop_columns(drop)))


def test_directory_with_shapes_equals_grib_reader(exported):
    spec = {"type": "Polygon", "coordinates": [[[-1, 46], [6, 46], [6, 52], [-1, 52], [-1, 46]]]}
    expected = GribReader(str(MULTI)).with_shapes(spec).to_table()
    result = TableReader(exported).with_shapes(spec).to_table()
    assert expected.num_rows > 0
    assert result.num_rows == expected.num_rows
    drop = [c for c in TABLE_ONLY if c in expected.column_names]
    assert canonical(result.drop_columns([c for c in drop if c in result.column_names])).equals(
        canonical(expected.drop_columns(drop))
    )


def test_a_dataset_without_partitioning_reads_the_directory(exported, multi):
    table, _ = multi
    dataset = pads.dataset(str(exported), format="parquet")
    assert canonical(TableReader(dataset).to_table()).equals(canonical(table))


def test_partitioned_directory_is_read(tmp_path, multi):
    table, messages = multi
    GribReader(str(MULTI)).to_parquet(str(tmp_path / "by_name"), partition_by=["shortName"])
    reader = TableReader(tmp_path / "by_name")
    assert len(reader) == 12
    assert canonical(reader.to_table()).equals(canonical(table))


def test_hive_directory_without_partition_columns_in_the_files(tmp_path, multi):
    table, _ = multi
    d = tmp_path / "hive"
    pads.write_dataset(table, d, format="parquet", partitioning=pads.partitioning(pa.schema([("shortName", pa.string())]), flavor="hive"))
    assert "shortName" not in pads.dataset(next(d.rglob("*.parquet"))).schema.names
    reader = TableReader(d)
    assert len(reader) == 12
    assert canonical(reader.to_table()).select(["message_id", "shortName", "Values"]).equals(
        canonical(table).select(["message_id", "shortName", "Values"])
    )


# ---- a multi-message file against its messages ------------------------------------------------------------------------


def test_fields_match_the_messages_in_order(multi):
    table, messages = multi
    fields = list(TableReader(table))
    assert len(fields) == len(messages) == 12
    for field, message in zip(fields, messages):
        assert field.field_id == message.get_grib_message_id()
        assert field.variable == message.variable
        assert field.level == message.level
        assert field.level_type == message.level_type
        assert field.step == message.step
        assert field.valid_time == message.valid_time
        assert field.get_data().equals(message.get_data())


def test_grids_are_told_apart_and_equal_grids_are_shared(multi):
    table, messages = multi
    fields = list(TableReader(table))
    ids = [f.grid_id for f in fields]
    assert len(set(ids)) == 2
    # the messages alternate between the two grids in this file: one grid_id per point set, whatever the variable
    points = {}
    for field, message in zip(fields, messages):
        data = message.get_data()
        points.setdefault(field.grid_id, set()).add((tuple(data["Latitudes"].to_pylist()), tuple(data["Longitudes"].to_pylist())))
    assert len(points) == 2
    assert all(len(v) == 1 for v in points.values())
    first, second = points.values()
    assert first != second
    reader = TableReader(table)
    reader.with_locations(locations(), neighbours=1).to_table()
    assert reader.location_cache_info() == {"grids": 2, "builds": 2}


def test_a_changed_point_makes_a_new_grid(multi):
    table, _ = multi
    first = table.slice(0, 1000)  # one field of the first grid
    values = pa.array(range(first.num_rows), pa.float64())
    # the same points with other values, under another field: same grid
    other = first.set_column(first.schema.get_field_index("Values"), "Values", values)
    other = other.set_column(other.schema.get_field_index("message_id"), "message_id", pa.array([99] * other.num_rows))
    same_grid = pa.concat_tables([first, other])
    assert len({f.grid_id for f in TableReader(same_grid)}) == 1
    # one latitude moved: another point set, another grid
    lat = first["Latitudes"].to_pylist()
    lat[-1] = lat[-1] + 0.25
    moved = first.set_column(first.schema.get_field_index("Latitudes"), "Latitudes", pa.array(lat, pa.float64()))
    moved = moved.set_column(moved.schema.get_field_index("message_id"), "message_id", pa.array([100] * moved.num_rows))
    two = TableReader(pa.concat_tables([first, moved]))
    assert len({f.grid_id for f in two}) == 2


# ---- where against GribReader ----------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "selection",
    [
        {"variable": "tprate"},
        {"variable": "10u", "step": 3},
        {"variable": ["10u", "tprate"], "step": 3},
        {"step": 3},
        {"variable": "tprate", "level": 0},
        {"variable": "none"},
    ],
)
def test_where_selects_the_fields_of_grib_reader(multi, selection):
    table, _ = multi
    expected = GribReader(str(MULTI)).where(**selection).to_table()
    result = TableReader(table).where(**selection).to_table()
    assert result.equals(expected), selection
    fields = list(TableReader(table).where(**selection))
    assert [f.field_id for f in fields] == [f.get_grib_message_id() for f in GribReader(str(MULTI)).where(**selection)]


def test_where_then_locations_equal_grib_reader(multi):
    table, _ = multi
    expected = GribReader(str(MULTI)).where(variable="10u", step=3).with_locations(locations()).to_table()
    result = TableReader(table).where(variable="10u", step=3).with_locations(locations()).to_table()
    assert result.num_rows > 0
    like_grib(result, expected)


# ---- the settings of #53 ---------------------------------------------------------------------------------------------

V1 = ["latitude", "longitude", "value"]
LEGACY = ["Latitudes", "Longitudes", "Values"]


def value_columns(table):
    return [c for c in table.column_names if c in (*V1, *LEGACY, "FileLongitudes", "file_longitude")]


def test_names_argument_of_the_reader(multi):
    table, _ = multi  # the table is in legacy names
    v1 = TableReader(table, names="v1").to_table()
    assert value_columns(v1) == ["latitude", "longitude", "value"]
    assert v1.equals(GribReader(str(MULTI), names="v1").to_table())
    locs = TableReader(table, names="v1").with_locations(locations(), neighbours=1).to_table()
    assert "latitude" in locs.column_names and "distance" in locs.column_names
    like_grib(locs, GribReader(str(MULTI), names="v1").with_locations(locations(), neighbours=1).to_table())


def test_a_both_table_keeps_its_file_longitudes():
    table = GribReader(str(HERE / "gep01.t00z.pgrb2a.0p50.f003"), longitudes="both").where(variable="gh", level=500).to_table()
    result = TableReader(table, longitudes="both").to_table()
    assert result.equals(table)


def test_longitudes_both_argument_of_the_reader(multi):
    table, _ = multi
    both = TableReader(table, longitudes="both").to_table()
    assert "FileLongitudes" in both.column_names
    assert both.equals(TableReader(table).to_table(longitudes="both"))
    assert both.drop_columns(["FileLongitudes"]).equals(table)


def test_settings_block_applies_to_table_readers(multi):
    table, _ = multi
    with gribtoarrow.settings(names="v1"):
        assert value_columns(TableReader(table).to_table()) == V1
        expected = GribReader(str(MULTI)).to_table()
        assert value_columns(expected) == V1
        assert TableReader(table).to_table().equals(expected)
    assert value_columns(TableReader(table).to_table()) == LEGACY


def test_the_argument_beats_the_reader_setting(multi):
    table, _ = multi
    reader = TableReader(table, names="v1")
    assert value_columns(reader.to_table(names="legacy")) == LEGACY
    assert value_columns(reader.to_table()) == V1
    # the columns of a located result do not depend on names= of a call: GribReader does the same
    located = reader.with_locations(locations()).to_table(names="legacy")
    expected = GribReader(str(MULTI), names="v1").with_locations(locations()).to_table(names="legacy")
    like_grib(located, expected)
    with gribtoarrow.settings(names="v1"):
        assert value_columns(TableReader(table, names="legacy").to_table()) == LEGACY
        assert value_columns(TableReader(table).to_table(names="legacy")) == LEGACY


# ---- re-reading -----------------------------------------------------------------------------------------------------


def test_readers_can_be_read_several_times(multi):
    table, _ = multi
    reader = TableReader(table).where(variable="10u").with_locations(locations(), neighbours=2)
    first = reader.to_table()
    assert reader.to_table().equals(first)
    maps = [list(reader.map(lambda f: (f.field_id, f.get_data().num_rows))) for _ in range(2)]
    assert maps[0] == maps[1] and len(maps[0]) == 6
    assert reader.to_table().equals(first)


def test_iterating_twice_gives_the_same_fields(multi):
    table, _ = multi
    reader = TableReader(table)
    ids = [f.field_id for f in reader]
    assert ids == [f.field_id for f in reader] == list(range(12))
    assert len(reader) == 12


def test_map_gives_the_same_as_iteration(multi):
    table, _ = multi
    reader = TableReader(table)
    mapped = list(reader.map(lambda f: f.get_data().num_rows))
    assert mapped == [f.get_data().num_rows for f in TableReader(table)]
    assert sum(mapped) == table.num_rows


# ---- bad inputs ------------------------------------------------------------------------------------------------------


def test_a_path_which_does_not_exist(tmp_path):
    with pytest.raises(FileNotFoundError):
        TableReader(tmp_path / "missing.parquet")
    with pytest.raises(FileNotFoundError):
        TableReader(str(tmp_path / "missing_directory"))


def test_touched_cells_on_a_grid_without_structure_say_so():
    table = GribReader(str(MIXED)).to_table()
    reader = TableReader(table)
    assert [g.axes is None for g in reader._all_grids()].count(True) == 2
    with pytest.raises(ValueError, match="no grid structure"):
        reader.with_shapes(
            {"type": "Polygon", "coordinates": [[[0, 50], [30, 50], [30, 70], [0, 70], [0, 50]]]}, cells="touched"
        )
    with pytest.raises(ValueError, match="no grid structure"):
        TableReader(table).with_shapes(
            {"type": "Polygon", "coordinates": [[[0, 50], [30, 50], [30, 70], [0, 70], [0, 50]]]}, cells="fraction"
        )


def test_a_table_with_coordinates_but_no_values_is_read_without_values():
    table = GribReader(str(LAMBERT)).to_table().select(["Latitudes", "Longitudes"])
    assert "Values" not in TableReader(table).to_table().column_names


def test_a_table_with_values_but_no_coordinates_is_rejected():
    table = GribReader(str(LAMBERT)).to_table().select(["Values", "shortName"])
    with pytest.raises(ValueError, match="grid coordinate"):
        TableReader(table)


# ---- the file longitudes of a longitudes="both" table ------------------------------------------------------------------

GEP = HERE / "gep01.t00z.pgrb2a.0p50.f003"


@pytest.fixture(scope="module")
def both_table():
    return GribReader(str(GEP), longitudes="both").where(variable="gh", level=500).to_table()


def test_file_output_returns_the_file_longitudes(both_table):
    expected = GribReader(str(GEP), longitudes="file").where(variable="gh", level=500).to_table()
    result = TableReader(both_table, longitudes="file").to_table()
    assert result.equals(expected)
    assert pc.max(result["Longitudes"]).as_py() > 180


def test_normalised_output_of_a_both_table(both_table):
    expected = GribReader(str(GEP)).where(variable="gh", level=500).to_table()
    assert TableReader(both_table, longitudes="normalised").to_table().equals(expected)


def test_both_table_locations_follow_the_file_longitudes(both_table):
    locs = pa.table({"lat": [45.0, -10.0], "lon": [-120.3, 200.0]})
    for mode in ("file", "both", "normalised"):
        expected = (
            GribReader(str(GEP), longitudes=mode).where(variable="gh", level=500).with_locations(locs, neighbours=1).to_table()
        )
        result = TableReader(both_table, longitudes=mode).with_locations(locs, neighbours=1).to_table()
        assert result.column_names == expected.column_names
        for name in ("nearestlongitude", "nearestfilelongitude"):
            if name in expected.column_names:
                assert result[name].equals(expected[name]), (mode, name)


def test_both_table_shapes_follow_the_file_longitudes(both_table):
    spec = {"type": "Polygon", "coordinates": [[[-130.0, 40.0], [-110.0, 40.0], [-110.0, 50.0], [-130.0, 50.0], [-130.0, 40.0]]]}
    expected = GribReader(str(GEP), longitudes="both").where(variable="gh", level=500).with_shapes(spec).to_table()
    result = TableReader(both_table, longitudes="both").with_shapes(spec).to_table()
    assert result.column_names == expected.column_names
    assert result.num_rows > 0
    columns = [n for n in expected.column_names if "ongitude" in n or n in ("Values", "Latitudes", "latitude")]
    assert result.select(columns).equals(expected.select(columns))
