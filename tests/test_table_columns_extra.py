"""Gaps in the tests of the column requirements and of the wide tables (``test_table_columns.py``, ``test_table_wide.py``):
the combined error, ``check()`` and ``raise_if_missing``, pruning of Parquet, lat / lon only tables, ``keep=`` with
neighbours and through ``to_parquet``, wide tables with ``where`` / ``keep=`` / a Parquet path, and the #53 settings."""

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import gribtoarrow._table as table_module
from gribtoarrow import TableCheck, TableReader
from gribtoarrow._table_requirements import CheckRow

LAT = [50.0, 51.0, 52.0, 53.0]
LON = [0.0, 1.0, 2.0, 3.0, 4.0]
STATIONS = pa.table(
    {"name": ["a", "b", "c"], "lat": [50.2, 52.9, 51.5], "lon": [0.1, 3.9, 2.2]}
)
FAR = pa.table({"name": ["far", "a"], "lat": [50.5, 50.0], "lon": [0.5, 0.0]})
STEPS = (0, 3)


def grid():
    lat = [a for a in LAT for _ in LON]
    lon = [b for _ in LAT for b in LON]
    return lat, lon


def value_of(v, s, i):
    """The value of variable ``v`` (index), step ``s`` at grid point ``i``: the same in the long and the wide tables."""
    return 100.0 * v + 10.0 * s + i


def sites(n):
    """A site per row, the same for every field: the grid point's own name (``s<point>``)."""
    return [f"s{i % 20}" for i in range(n)]


def long_table(**extra):
    """A long table of two variables (t, u) at two steps of the 4 x 5 grid, with the grid point ``point`` and ``site``."""
    lat, lon = grid()
    n = len(lat)
    columns = {
        name: []
        for name in (
            "shortName",
            "step",
            "datetime",
            "level",
            "Latitudes",
            "Longitudes",
            "Values",
            "point",
        )
    }
    for v, name in enumerate(("t", "u")):
        for s in STEPS:
            columns["shortName"] += [name] * n
            columns["step"] += [s] * n
            columns["datetime"] += [1_700_000_000_000_000 + s * 3_600_000_000] * n
            columns["level"] += [2] * n
            columns["Latitudes"] += lat
            columns["Longitudes"] += lon
            columns["Values"] += [value_of(v, s, i) for i in range(n)]
            columns["point"] += list(range(n))
    columns["datetime"] = pa.array(columns["datetime"], pa.timestamp("us"))
    table = pa.table(columns)
    for name, column in extra.items():
        table = table.append_column(
            name, column(table.num_rows) if callable(column) else column
        )
    return table


def wide_table(**extra):
    """The wide table of the long one: the rows of a step (the identifying columns and the grid) once, one column per
    variable (t, u) and the ``site`` and ``point`` columns of the grid points."""
    lat, lon = grid()
    n = len(lat)
    columns = {
        "step": [],
        "datetime": [],
        "level": [],
        "Latitudes": [],
        "Longitudes": [],
        "t": [],
        "u": [],
    }
    for s in STEPS:
        columns["step"] += [s] * n
        columns["datetime"] += [1_700_000_000_000_000 + s * 3_600_000_000] * n
        columns["level"] += [2] * n
        columns["Latitudes"] += lat
        columns["Longitudes"] += lon
        columns["t"] += [value_of(0, s, i) for i in range(n)]
        columns["u"] += [value_of(1, s, i) for i in range(n)]
    columns["datetime"] = pa.array(columns["datetime"], pa.timestamp("us"))
    table = pa.table(columns)
    table = table.append_column("site", pa.array(sites(n) * len(STEPS)))
    table = table.append_column(
        "point", pa.array(list(range(n)) * len(STEPS), pa.int64())
    )
    for name, column in extra.items():
        table = table.append_column(
            name, column(table.num_rows) if callable(column) else column
        )
    return table


def point_of():
    lat, lon = grid()
    return {(a, b): i for i, (a, b) in enumerate(zip(lat, lon))}


def value_at():
    """(latitude, longitude) -> the value of t at step 0, the lookup of the results."""
    lat, lon = grid()
    return {(a, b): value_of(0, 0, i) for i, (a, b) in enumerate(zip(lat, lon))}


# ---- the combined error and the reader after a failed call -------------------------------------------------------------


def test_one_call_with_several_missing_roles_lists_every_role_and_operation():
    table = long_table().select(
        ["Latitudes", "Longitudes", "Values", "shortName", "step"]
    )  # no valid time, no level
    reader = TableReader(table)
    # three missing roles in one call: each is listed, the one the table has (step) is not
    with pytest.raises(ValueError) as error:
        reader.where(level=2, member=1, parameter_id=3, step=0)
    message = str(error.value)
    assert "where(level=...) needs a level column" in message
    assert "where(member=...) needs a member column" in message
    assert "where(parameter_id=...) needs a parameter id column" in message
    assert "where(step=...)" not in message
    assert "The table lacks columns the pipeline needs" in message
    assert (
        "The table has: ['Latitudes', 'Longitudes', 'Values', 'shortName', 'step']"
        in message
    )

    with pytest.raises(
        ValueError,
        match="with_locations\\(local_time=True\\) needs a valid time column",
    ):
        reader.with_locations(STATIONS, local_time=True)

    with pytest.raises(ValueError) as error:
        reader.to_parquet("out.parquet", partition_by=["x", "y"])
    message = str(error.value)
    assert "to_parquet(partition_by=['x']) needs the column 'x'" in message
    assert "to_parquet(partition_by=['y']) needs the column 'y'" in message


def test_a_failed_configuring_call_leaves_the_reader_unchanged(tmp_path):
    table = long_table().drop_columns(["datetime"])
    reader = TableReader(table)
    with pytest.raises(ValueError, match="needs a valid time column"):
        reader.with_locations(STATIONS, local_time=True)
    with pytest.raises(ValueError, match="needs the column 'nope'"):
        reader.where(nope=1)
    assert reader.check().ok
    # a subsequent valid pipeline works and equals that of a fresh reader
    result = reader.where(variable="t").with_locations(STATIONS).to_table()
    fresh = TableReader(table).where(variable="t").with_locations(STATIONS).to_table()
    assert result.equals(fresh)
    # the failed local_time call was not recorded: the reader still works for a plain location search
    assert reader.with_locations(STATIONS).to_table().equals(fresh)


def test_a_failed_terminal_call_leaves_nothing_behind(tmp_path):
    table = long_table().drop_columns(["step"])
    reader = TableReader(table)
    with pytest.raises(ValueError, match="partition_by"):
        reader.to_parquet(tmp_path / "bad", partition_by=["step"])
    assert reader.check().ok
    out = tmp_path / "good"
    reader.where(variable="t").to_parquet(out, partition_by=["shortName"])
    # (the partitioned directory itself does not read back: see the xfail test below)
    files = sorted(out.rglob("*.parquet"))
    assert files and all("shortName=t" in str(f) for f in files)
    assert sum(pq.ParquetFile(f).metadata.num_rows for f in files) == 2 * len(grid()[0])


@pytest.mark.xfail(
    reason="to_parquet(partition_by=...) writes the dictionary column shortName with a different index width (int8 or "
    "int32) per partition, so the directory can not be read back by pyarrow (also for GribReader.to_parquet)",
    strict=True,
    raises=Exception,
)
def test_a_partitioned_directory_written_by_to_parquet_reads_back(tmp_path):
    table = long_table().drop_columns(["point"])
    out = tmp_path / "partitioned"
    TableReader(table).to_parquet(out, partition_by=["shortName"])
    assert pq.read_table(out).num_rows == table.num_rows


# ---- check() and raise_if_missing() ------------------------------------------------------------------------------------


def test_check_of_a_complete_pipeline_is_ok():
    pytest.importorskip("tzfpy")  # local_time=True looks the zones up
    reader = TableReader(long_table(site=lambda n: pa.array(sites(n))), keep=["point"])
    reader = reader.where(variable="t").with_locations(STATIONS, local_time=True)
    check = reader.check()
    assert isinstance(check, TableCheck)
    assert check.ok and check.missing == () and bool(check)
    assert check.raise_if_missing() is None
    assert "<TableCheck ok>" in repr(check)


def test_check_of_a_broken_pipeline_lists_the_missing_roles_without_raising():
    # no call can record a missing need (each raises first), so the needs of a reader are seeded directly: a need
    # recorded but not met by the table must be reported, not raised
    table = long_table().drop_columns(["level"])
    reader = TableReader(table).where(variable="t")
    seeded = reader._where_needs
    from gribtoarrow._table_requirements import Need

    seeded.append(Need("where(level=...)", "level"))
    check = reader.check()  # does not raise
    assert not check.ok
    assert [row.operation for row in check.missing] == ["where(level=...)"]
    assert check.missing[0].accepted == ("level",) and check.missing[0].found is None
    assert "where(level=...): level -> MISSING" in repr(check)
    # the error of the real read is the message of raise_if_missing
    with pytest.raises(ValueError) as error:
        check.raise_if_missing()
    with pytest.raises(ValueError) as actual:
        reader.to_table()
    assert str(actual.value) == str(error.value)
    assert "where(level=...) needs a level column (one of: level)" in str(actual.value)


def test_check_of_a_wide_table_finds_the_mapping():
    reader = TableReader(wide_table(), variables={"t": "2t", "u": "10u"}).where(
        variable="2t", level=2
    )
    check = reader.check()
    assert check.ok
    found = {row.operation: row.found for row in check.rows}
    assert found["where(variable=...)"] == "variables="
    assert found["where(level=...)"] == "level"


def test_check_of_a_lat_lon_only_table():
    lat_lon = long_table().select(["Latitudes", "Longitudes"])
    reader = TableReader(lat_lon).with_locations(STATIONS)
    assert reader.check().ok
    assert [row.role for row in reader.check().rows] == ["latitude", "longitude"]
    # a need of a value, which the table lacks, is reported with the table's columns
    with pytest.raises(ValueError, match="needs a value column"):
        reader.with_locations(STATIONS, nearest="valid")
    # the where is refused at its call: the variable is needed and the table has none
    with pytest.raises(
        ValueError, match="where\\(variable=...\\) needs a variable"
    ) as error:
        TableReader(lat_lon).where(variable="t")
    assert "The table has: ['Latitudes', 'Longitudes']" in str(error.value)


def test_check_message_lists_every_missing_row_once():
    check = TableCheck(
        [
            CheckRow("where(level=...)", "level", ("level",), None),
            CheckRow(
                "with_locations(local_time=True)",
                "valid_time",
                ("datetime", "valid_time"),
                None,
            ),
            CheckRow("to_parquet(partition_by=['x'])", "x", ("x",), None),
            CheckRow(
                "reading the grid", "latitude", ("Latitudes", "latitude"), "Latitudes"
            ),
        ],
        ["Latitudes", "Longitudes"],
    )
    message = check.message()
    for part in (
        "where(level=...) needs a level column",
        "with_locations(local_time=True) needs a valid time column (one of: datetime, valid_time)",
        "to_parquet(partition_by=['x']) needs the column 'x' (one of: x)",
    ):
        assert part in message
    assert "reading the grid" not in message
    assert message.endswith("The table has: ['Latitudes', 'Longitudes']")
    with pytest.raises(ValueError) as error:
        check.raise_if_missing()
    assert str(error.value) == message


# ---- pruning -------------------------------------------------------------------------------------------------------------


@pytest.fixture
def pruned_path(tmp_path):
    table = long_table(
        unused1=lambda n: pa.array(["x" * 50] * n),
        unused2=lambda n: pa.array(range(n), pa.int64()),
        site=lambda n: pa.array(sites(n)),
    )
    path = tmp_path / "pruned.parquet"
    pq.write_table(table, path)
    return path


@pytest.fixture
def scans(monkeypatch):
    seen = []
    scan = table_module._scan

    def recording(dataset, columns):
        seen.append(list(columns))
        return scan(dataset, columns)

    monkeypatch.setattr(table_module, "_scan", recording)
    return seen


IDENTITY_AND_GRID = {
    "shortName",
    "step",
    "datetime",
    "level",
    "Latitudes",
    "Longitudes",
    "Values",
}


def test_nearest_only_reads_the_grid_the_value_and_the_identity(pruned_path, scans):
    reader = TableReader(pruned_path).with_locations(STATIONS)
    reader.to_table()
    assert len(scans) == 1
    assert set(scans[0]) == IDENTITY_AND_GRID
    assert set(reader.columns_read) == IDENTITY_AND_GRID


def test_nearest_and_local_time_read_the_same_columns(pruned_path, scans):
    pytest.importorskip("tzfpy")  # local_time=True looks the zones up
    reader = TableReader(pruned_path).with_locations(STATIONS, local_time=True)
    out = reader.to_table()
    assert set(scans[0]) == IDENTITY_AND_GRID
    assert "local_datetime" in out.column_names


def test_where_variable_and_keep_read_the_variable_and_the_kept_column_only(
    pruned_path, scans
):
    reader = (
        TableReader(pruned_path, keep=["site"])
        .where(variable="t")
        .with_locations(STATIONS)
    )
    out = reader.to_table()
    assert set(scans[0]) == IDENTITY_AND_GRID | {"site"}
    assert "unused1" not in reader.columns_read and "unused2" not in reader.columns_read
    assert set(out["site"].to_pylist()) <= set(sites(20))
    assert out.num_rows == 2 * 3  # two steps of t, three stations


def test_a_later_call_needing_another_column_reads_again_once(pruned_path, scans):
    reader = TableReader(pruned_path).with_locations(STATIONS)
    reader.to_table()
    assert len(scans) == 1
    reader.where(
        unused2=0
    )  # a column the first read did not need (the first row of every field has 0)
    reader.to_table()
    assert len(scans) == 2 and "unused2" in scans[1]
    assert "unused1" not in scans[1] and "unused1" not in reader.columns_read
    reader.to_table()  # nothing new is needed: no third read
    assert len(scans) == 2


# ---- a table of coordinates only, from Parquet ----------------------------------------------------------------------------


def test_a_coordinates_only_parquet_file_is_one_field_without_values(tmp_path, scans):
    lat, lon = grid()
    path = tmp_path / "grid.parquet"
    pq.write_table(
        pa.table(
            {"Latitudes": lat, "Longitudes": lon, "unused": list(range(len(lat)))}
        ),
        path,
    )
    reader = TableReader(path)
    assert len(reader) == 1
    located = reader.with_locations(STATIONS).to_table()
    assert "value" not in located.column_names and located.num_rows == 3
    assert set(scans[0]) == {"Latitudes", "Longitudes"}
    shaped = (
        TableReader(path)
        .with_shapes(
            {
                "s": {
                    "type": "Polygon",
                    "coordinates": [
                        [
                            [0.5, 50.5],
                            [3.5, 50.5],
                            [3.5, 52.5],
                            [0.5, 52.5],
                            [0.5, 50.5],
                        ]
                    ],
                }
            },
            cells="centre",
        )
        .to_table()
    )
    assert "value" not in shaped.column_names and shaped.num_rows > 0
    assert shaped.column_names[-2:] == ["latitude", "longitude"]
    for call in (
        lambda: TableReader(path).with_locations(STATIONS, nearest="valid").to_table(),
        lambda: (
            TableReader(path).with_locations(STATIONS, interpolate="idw").to_table()
        ),
    ):
        with pytest.raises(ValueError, match="needs a value column"):
            call()
    assert TableReader(path).check().ok


# ---- keep= with neighbours, outside the grid, and through to_parquet --------------------------------------------------------


def test_keep_with_four_neighbours_carries_each_rank_its_own_point():
    table = long_table(site=lambda n: pa.array(sites(n)))
    values, points = value_at(), point_of()
    reader = (
        TableReader(table, keep=["site", "point"])
        .where(variable="t", step=0)
        .with_locations(STATIONS, neighbours=4)
    )
    out = reader.to_table()
    assert out.column_names[-3:] == ["rank", "site", "point"]
    assert out.num_rows == 3 * 4
    assert sorted(set(out["rank"].to_pylist())) == [1, 2, 3, 4]
    for row in out.to_pylist():
        key = (row["nearestlatitude"], row["nearestlongitude"])
        assert row["point"] == points[key]
        assert row["site"] == f"s{points[key]}"
        assert row["value"] == values[key]


def test_keep_with_neighbours_and_a_location_outside_the_grid_carries_nulls():
    table = long_table(site=lambda n: pa.array(sites(n)))
    reader = (
        TableReader(table, keep=["site"])
        .where(variable="t", step=0)
        .with_locations(FAR, neighbours=4, max_distance=1.0)
    )
    rows = reader.to_table().to_pylist()
    far = [r for r in rows if r["name"] == "far"]
    assert len(far) == 1 and far[0]["site"] is None and far[0]["value"] is None
    inside = [r for r in rows if r["name"] == "a"]
    # only the grid point at the location is within 1 km: one row, with its own site
    assert len(inside) == 1 and inside[0]["site"] == "s0"


def test_keep_through_to_parquet_round_trip(tmp_path):
    table = long_table(site=lambda n: pa.array(sites(n)))
    values, points = value_at(), point_of()
    out = tmp_path / "located.parquet"
    TableReader(table, keep=["site", "point"]).where(
        variable="t", step=0
    ).with_locations(STATIONS, neighbours=4).to_parquet(out, with_locations=True)
    back = pq.read_table(out)
    assert "site" in back.column_names and "point" in back.column_names
    assert back.num_rows == 12
    for row in back.to_pylist():
        key = (row["nearestlatitude"], row["nearestlongitude"])
        assert row["point"] == points[key] and row["site"] == f"s{points[key]}"
        assert row["value"] == values[key]


def test_keep_with_idw_is_rejected_before_anything_is_read(pruned_path, scans):
    reader = TableReader(pruned_path, keep=["site"]).where(variable="t")
    with pytest.raises(ValueError, match="interpolate='idw'"):
        reader.with_locations(STATIONS, interpolate="idw")
    assert scans == []


# ---- wide tables ---------------------------------------------------------------------------------------------------------


def test_where_variable_selects_the_mapped_column():
    reader = TableReader(wide_table(), variables={"t": "2t", "u": "10u"})
    assert [f.variable for f in reader] == ["2t", "10u"] * len(
        STEPS
    )  # step-major: a field per step and variable
    selected = (
        TableReader(wide_table(), variables={"t": "2t", "u": "10u"})
        .where(variable="10u")
        .to_table()
    )
    assert set(selected["shortName"].to_pylist()) == {"10u"}
    assert selected.num_rows == 2 * len(grid()[0])


def test_where_level_is_satisfied_by_the_mapping_metadata():
    table = wide_table().drop_columns(["level"])
    mapping = {
        "t": {"variable": "2t", "level": 500},
        "u": {"variable": "10u", "level": 850},
    }
    reader = TableReader(table, variables=mapping).where(level=500)
    assert reader.check().ok
    assert set(reader.to_table()["shortName"].to_pylist()) == {"2t"}
    # without a mapping level, a level column is needed, and the table has none
    with pytest.raises(ValueError, match=r"where\(level=\.\.\.\) needs a level column"):
        TableReader(table, variables={"t": "2t", "u": "10u"}).where(level=500)


def test_keep_with_wide_input_carries_the_column_into_all_results():
    table = wide_table()
    reader = TableReader(table, variables={"t": "2t", "u": "10u"}, keep=["site"]).where(
        variable="2t"
    )
    field = next(iter(reader))
    data = field.get_data()
    assert data.column_names[-1] == "site" and data["site"].to_pylist() == sites(20)
    located = reader.with_locations(STATIONS).to_table()
    assert located.column_names[-1] == "site"
    points = point_of()
    for row in located.to_pylist():
        assert (
            row["site"]
            == f"s{points[(row['nearestlatitude'], row['nearestlongitude'])]}"
        )


def test_a_mapping_that_names_a_missing_and_a_non_numeric_column_is_rejected():
    table = wide_table().append_column("name", pa.array(["n"] * wide_table().num_rows))
    with pytest.raises(ValueError, match=r"'name'.*numeric"):
        TableReader(table, variables={"name": "x", "t": "2t"})
    with pytest.raises(ValueError, match="'nope'"):
        TableReader(table, variables={"nope": "2t", "t": "2t"})


def test_a_wide_table_with_a_value_column_is_ambiguous_and_names_it():
    table = wide_table().append_column(
        "Values", pa.array([0.0] * wide_table().num_rows)
    )
    with pytest.raises(ValueError, match="ambiguous.*'Values'"):
        TableReader(table, variables={"t": "2t", "u": "10u"})


def test_wide_parquet_path_reads_only_mapped_and_needed_columns(tmp_path, scans):
    table = wide_table(unused=lambda n: pa.array(["x" * 50] * n))
    path = tmp_path / "wide.parquet"
    pq.write_table(table, path)
    reader = TableReader(path, variables={"t": "2t", "u": "10u"}).where(variable="2t")
    out = reader.to_table()
    assert len(scans) == 1
    assert set(scans[0]) == {
        "step",
        "datetime",
        "level",
        "Latitudes",
        "Longitudes",
        "t",
        "u",
    }
    assert "unused" not in reader.columns_read and "site" not in reader.columns_read
    assert out.num_rows == 2 * len(grid()[0])
    assert out.equals(
        TableReader(table, variables={"t": "2t", "u": "10u"})
        .where(variable="2t")
        .to_table()
    )


def test_wide_input_with_names_v1_and_longitudes_both_equals_the_long_input(tmp_path):
    lat, lon = grid()
    file_lon = [
        x + 360.0 if x < 2.0 else x for x in lon
    ]  # the longitudes as a file might store them
    long = long_table().append_column(
        "FileLongitudes", pa.array(file_lon * 4, pa.float64())
    )
    wide = wide_table().append_column(
        "FileLongitudes", pa.array(file_lon * len(STEPS), pa.float64())
    )
    mapping = {"t": "t", "u": "u"}
    settings = {"names": "v1", "longitudes": "both"}
    # the fields of a variable are the same in both (the message_id of a wide field is its position among the mapped
    # columns, so it is compared apart)
    without = ["message_id", "shortName"]
    from_long = TableReader(long, **settings).where(variable="t")
    from_wide = TableReader(wide, variables=mapping, **settings).where(variable="t")
    out_long, out_wide = from_long.to_table(), from_wide.to_table()
    assert out_wide.column_names == out_long.column_names
    assert "file_longitude" in out_wide.column_names
    assert out_wide.drop_columns(without).equals(out_long.drop_columns(without))
    located_long = (
        TableReader(long, **settings)
        .where(variable="t")
        .with_locations(STATIONS)
        .to_table()
    )
    located_wide = (
        TableReader(wide, variables=mapping, **settings)
        .where(variable="t")
        .with_locations(STATIONS)
        .to_table()
    )
    assert located_wide.column_names == located_long.column_names
    assert located_wide.drop_columns(without).equals(located_long.drop_columns(without))
    shapes = {
        "s": {
            "type": "Polygon",
            "coordinates": [
                [[0.5, 50.5], [3.5, 50.5], [3.5, 52.5], [0.5, 52.5], [0.5, 50.5]]
            ],
        }
    }
    shaped_long = (
        TableReader(long, **settings).where(variable="t").with_shapes(shapes).to_table()
    )
    shaped_wide = (
        TableReader(wide, variables=mapping, **settings)
        .where(variable="t")
        .with_shapes(shapes)
        .to_table()
    )
    assert shaped_wide.drop_columns(without).equals(shaped_long.drop_columns(without))
