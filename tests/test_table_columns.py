"""``TableReader``: the columns a pipeline needs (issue #43 follow-up).

A table needs only the columns the pipeline uses, known from what the user asked of the reader at run time. The schema is
checked (never the data) at the configuring calls and at the first read, with one error listing everything missing;
``reader.check()`` reports it; only the needed columns are read; a table may have no value column; ``keep=`` carries
extra columns into the results.
"""

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

import gribtoarrow._table as table_module
from gribtoarrow import GribReader, TableCheck, TableReader

LAT = [50.0, 51.0, 52.0, 53.0]
LON = [0.0, 1.0, 2.0, 3.0, 4.0]
NI = len(LON)


def grid():
    lat = [a for a in LAT for _ in LON]
    lon = [b for _ in LAT for b in LON]
    return lat, lon


def long_table(variables=("t", "u"), steps=(0, 3), value=True, **extra):
    """A long table of a regular 4 x 5 grid: one field per (variable, step), ``point`` is the position in the grid."""
    lat, lon = grid()
    n = len(lat)
    columns = {name: [] for name in ("shortName", "step", "datetime", "level", "Latitudes", "Longitudes", "Values", "point")}
    for v, name in enumerate(variables):
        for s in steps:
            columns["shortName"] += [name] * n
            columns["step"] += [s] * n
            columns["datetime"] += [pa.scalar(1_700_000_000_000_000 + s * 3_600_000_000, pa.timestamp("us")).as_py()] * n
            columns["level"] += [2] * n
            columns["Latitudes"] += lat
            columns["Longitudes"] += lon
            columns["Values"] += [100.0 * v + 10.0 * s + i for i in range(n)]
            columns["point"] += list(range(n))
    columns["datetime"] = pa.array(columns["datetime"], pa.timestamp("us"))
    table = pa.table(columns)
    if not value:
        table = table.drop_columns(["Values"])
    for name, column in extra.items():
        table = table.append_column(name, column(table.num_rows) if callable(column) else column)
    return table


STATIONS = pa.table({"name": ["a", "b", "c"], "lat": [50.2, 52.9, 51.5], "lon": [0.1, 3.9, 2.2]})


def box(lon0, lat0, lon1, lat1):
    return {"type": "Polygon", "coordinates": [[[lon0, lat0], [lon1, lat0], [lon1, lat1], [lon0, lat1], [lon0, lat0]]]}


SHAPES = {"s": box(0.5, 50.5, 3.5, 52.5)}


# ---- value-optional tables --------------------------------------------------------------------------------------------


def test_a_table_of_coordinates_only_is_enough_for_nearest_and_shapes():
    table = long_table().select(["Latitudes", "Longitudes"])
    located = TableReader(table).with_locations(STATIONS).to_table()
    assert "value" not in located.column_names
    assert located.column_names[-3:] == ["distance", "nearestlatitude", "nearestlongitude"]
    assert located.num_rows == 3 * 1  # the table is one field (no identifying column)
    expected = TableReader(long_table()).where(variable="t", step=0).with_locations(STATIONS).to_table()
    assert located.column("nearestlatitude").to_pylist() == expected.column("nearestlatitude").to_pylist()

    in_shapes = TableReader(table).with_shapes(SHAPES).to_table()
    assert "value" not in in_shapes.column_names
    assert in_shapes.column_names[-2:] == ["latitude", "longitude"]
    assert in_shapes.num_rows > 0


def test_get_data_and_to_table_of_a_table_without_values_have_no_value_column():
    table = long_table(value=False)
    reader = TableReader(table)
    assert len(reader) == 4
    field = next(iter(reader))
    assert field.get_data().column_names == ["Latitudes", "Longitudes"]
    assert reader.to_table().column_names == [
        "message_id", "shortName", "parameterId", "step", "startStep", "level", "typeOfLevel", "datetime", "Latitudes", "Longitudes",
    ]
    assert TableReader(table, names="v1").to_table().column_names[-2:] == ["latitude", "longitude"]


def test_neighbours_work_without_values_and_rank_is_there():
    table = long_table(value=False)
    out = TableReader(table).where(variable="t", step=0).with_locations(STATIONS, neighbours=3).to_table()
    assert "value" not in out.column_names
    assert out.column_names[-1] == "rank"
    assert out.num_rows == 9


def test_nearest_valid_and_idw_need_values():
    table = long_table(value=False)
    with pytest.raises(ValueError, match=r"with_locations\(nearest='valid'\) needs a value column"):
        TableReader(table).with_locations(STATIONS, nearest="valid")
    with pytest.raises(ValueError, match=r"with_locations\(interpolate='idw'\) needs a value column"):
        TableReader(table).with_locations(STATIONS, neighbours=3, interpolate="idw")
    # a failed call changed nothing: the reader still works
    reader = TableReader(table)
    with pytest.raises(ValueError):
        reader.with_locations(STATIONS, nearest="valid")
    assert reader.to_table().num_rows == 4 * 20


def test_an_empty_result_of_a_table_without_values_has_the_columns_of_a_full_one():
    table = long_table(value=False, site=lambda n: pa.array(["x"] * n))
    full = TableReader(table, keep=["site"]).where(variable="t", step=0).with_locations(STATIONS).to_table()
    none = TableReader(table, keep=["site"]).where(variable="nope").with_locations(STATIONS).to_table()
    assert none.num_rows == 0
    assert none.schema.names == full.schema.names
    assert none.schema.types == full.schema.types


# ---- requirements and one combined error ------------------------------------------------------------------------------


def test_local_time_needs_a_valid_time_column():
    table = long_table().drop_columns(["datetime"])
    with pytest.raises(ValueError, match=r"with_locations\(local_time=True\) needs a valid time column \(one of: datetime, valid_time\)"):
        TableReader(table).with_locations(STATIONS, local_time=True)


def test_where_needs_the_role_of_each_keyword():
    table = long_table().drop_columns(["level", "step"])
    with pytest.raises(ValueError) as error:
        TableReader(table).where(level=2, step=3, variable="t")
    message = str(error.value)
    assert "where(level=...) needs a level column (one of: level)" in message
    assert "where(step=...) needs a step column" in message
    assert "variable" not in message.split("The table has")[0]
    assert "The table has: ['shortName'" in message
    # names of the other naming are accepted
    table = long_table().rename_columns(
        ["variable", "step", "valid_time", "level", "latitude", "longitude", "value", "point"]
    )
    assert TableReader(table).where(variable="t", valid_time=table["valid_time"][0].as_py()).to_table().num_rows == 20
    assert TableReader(table).where(shortName="t").to_table().num_rows == 40  # the alias of the role


def test_one_error_lists_every_missing_role_of_a_call():
    table = long_table(value=False).drop_columns(["datetime"])
    with pytest.raises(ValueError) as error:
        TableReader(table).with_locations(STATIONS, local_time=True, nearest="valid")
    message = str(error.value)
    assert "local_time=True" in message and "nearest='valid'" in message
    assert "a valid time column" in message and "a value column" in message
    assert message.count("The table has") == 1


def test_construction_checks_coordinates_field_by_and_keep_together():
    table = pa.table({"a": [1.0], "b": [2.0]})
    with pytest.raises(ValueError) as error:
        TableReader(table, field_by=["nope"], keep=["gone"])
    message = str(error.value)
    assert "latitude" in message and "longitude" in message
    assert "field_by=['nope']" in message and "keep=['gone']" in message


def test_the_terminal_call_is_checked_with_the_plan(tmp_path):
    reader = TableReader(long_table()).where(variable="t")
    with pytest.raises(ValueError) as error:
        reader.to_parquet(tmp_path / "out", partition_by=["shortName", "site", "other"])
    message = str(error.value)
    assert "to_parquet(partition_by=['site'])" in message and "to_parquet(partition_by=['other'])" in message
    assert "shortName'" not in message.split("The table has")[0]
    assert not (tmp_path / "out").exists()
    # the failed terminal call is forgotten: the reader still reads
    assert reader.to_table().num_rows == 40


def test_partition_by_reads_the_column_it_needs(tmp_path):
    table = long_table(site=lambda n: pa.array(["x"] * n))
    reader = TableReader(table).where(variable="t")
    first = reader.to_table()  # reads without `site`... it is not an identifying column
    assert "site" not in reader.columns_read
    reader.to_parquet(tmp_path / "out", partition_by=["site"])
    assert "site" in reader.columns_read
    assert (tmp_path / "out" / "site=x").is_dir()
    assert reader.to_table().equals(first)


def test_where_on_a_column_which_is_not_an_identifying_one(tmp_path):
    # the second variable is at site y: where() on the column selects its fields
    table = long_table(site=lambda n: pa.array(["x"] * (n // 2) + ["y"] * (n - n // 2)))
    reader = TableReader(table, field_by=["shortName", "step", "site"]).where(site="y")
    assert set(reader.to_table()["shortName"].to_pylist()) == {"u"}
    assert "site" in reader.columns_read
    with pytest.raises(ValueError, match=r"where\(nope=...\) needs the column 'nope'"):
        reader.where(nope=1)


# ---- check() ------------------------------------------------------------------------------------------------------------


def test_check_reports_every_need_and_raises_nothing():
    table = long_table().drop_columns(["level"])
    reader = TableReader(table).where(variable="t").with_locations(STATIONS, nearest="valid")
    report = reader.check()
    assert isinstance(report, TableCheck)
    assert report.ok and not report.missing
    by = {(r.operation, r.role): r.found for r in report.rows}
    assert by[("reading the grid", "latitude")] == "Latitudes"
    assert by[("reading the grid", "longitude")] == "Longitudes"
    assert by[("where(variable=...)", "variable")] == "shortName"
    assert by[("with_locations(nearest='valid')", "value")] == "Values"
    assert "Latitudes" in repr(report) and "-> shortName" in repr(report)
    assert report.columns == tuple(table.column_names)
    assert bool(report)


def test_check_reads_no_data(tmp_path, monkeypatch):
    path = tmp_path / "t.parquet"
    pq.write_table(long_table(), path)
    reader = TableReader(path).where(variable="t")

    def refuse(*args, **kwargs):
        raise AssertionError("the data was read")

    monkeypatch.setattr(table_module, "_scan", refuse)
    assert reader.check().ok
    assert "not read yet" in repr(reader)
    assert reader.columns_read is None


def test_a_failed_terminal_call_is_not_part_of_the_plan(tmp_path):
    reader = TableReader(long_table(value=False))
    with pytest.raises(ValueError):
        reader.to_parquet(tmp_path / "x", partition_by=["nope"])
    assert reader.check().ok
    assert {r.role for r in reader.check().rows} == {"latitude", "longitude"}


def test_check_lists_a_missing_need_of_the_construction_arguments_only_by_raising():
    # the schema is known at construction, so a reader which could not run is never built
    with pytest.raises(ValueError, match="field_by"):
        TableReader(long_table(), field_by=["nope"])


# ---- only the needed columns are read ---------------------------------------------------------------------------------


def test_only_the_needed_columns_are_read_from_parquet(tmp_path, monkeypatch):
    table = long_table(unused=lambda n: pa.array(["x" * 400] * n), other=lambda n: pa.array(range(n)))
    path = tmp_path / "t.parquet"
    pq.write_table(table, path)
    seen = []
    scan = table_module._scan
    monkeypatch.setattr(table_module, "_scan", lambda dataset, columns: seen.append(list(columns)) or scan(dataset, columns))

    reader = TableReader(path).where(variable="t").with_locations(STATIONS)
    result = reader.to_table()
    assert len(seen) == 1
    assert "unused" not in seen[0] and "other" not in seen[0]
    assert set(seen[0]) == {"shortName", "step", "datetime", "level", "Latitudes", "Longitudes", "Values"}
    assert reader.columns_read == [n for n in table.column_names if n in seen[0]]
    assert result.equals(TableReader(table).where(variable="t").with_locations(STATIONS).to_table())
    # the same pipeline again does not read again
    reader.to_table()
    assert len(seen) == 1


def test_pruning_reads_far_fewer_bytes(tmp_path, monkeypatch):
    table = long_table(unused=lambda n: pa.array(["x" * 4000] * n))
    path = tmp_path / "t.parquet"
    pq.write_table(table, path, compression="none")
    sizes = []
    scan = table_module._scan

    def measured(dataset, columns):
        result = scan(dataset, columns)
        sizes.append(result.nbytes)
        return result

    monkeypatch.setattr(table_module, "_scan", measured)
    pruned = TableReader(path)
    pruned.to_table()
    everything = TableReader(path, keep=["unused"])
    everything.to_table()
    assert "unused" not in pruned.columns_read and "unused" in everything.columns_read
    assert sizes[0] * 50 < sizes[1]


def test_a_table_source_is_selected_down_too():
    table = long_table(unused=lambda n: pa.array(["x"] * n))
    reader = TableReader(table)
    reader.to_table()
    assert "unused" not in reader.columns_read


def test_a_later_call_which_needs_another_column_reads_again(tmp_path, monkeypatch):
    table = long_table(site=lambda n: pa.array(["x"] * n), unused=lambda n: pa.array(range(n)))
    path = tmp_path / "t.parquet"
    pq.write_table(table, path)
    seen = []
    scan = table_module._scan
    monkeypatch.setattr(table_module, "_scan", lambda d, c: seen.append(list(c)) or scan(d, c))
    reader = TableReader(path)
    reader.to_table()
    assert "site" not in seen[0]
    reader.where(site="x")
    assert reader.to_table().num_rows == 80
    assert len(seen) == 2 and "site" in seen[1] and "unused" not in seen[1]


def test_a_one_shot_stream_is_read_once_and_pruned_afterwards():
    table = long_table(unused=lambda n: pa.array(["x"] * n), site=lambda n: pa.array(["x"] * n))
    stream = pa.RecordBatchReader.from_batches(table.schema, table.to_batches())
    reader = TableReader(stream)
    first = reader.to_table()
    assert "unused" not in reader.columns_read
    reader.where(site="x")  # a column which was pruned: still available, the stream was kept
    assert reader.to_table().equals(first)
    assert "site" in reader.columns_read


# ---- keep= ------------------------------------------------------------------------------------------------------------


def sited(n):
    return pa.array([f"s{i % 20}" for i in range(n)])


def test_keep_unknown_or_clashing_columns_are_rejected():
    table = long_table(site=sited)
    with pytest.raises(ValueError, match="keep=\\['nope'\\]"):
        TableReader(table, keep=["nope"])
    for clash in ("Values", "Latitudes", "step", "shortName", "datetime"):
        with pytest.raises(ValueError, match="already a column of the results"):
            TableReader(table, keep=[clash])
    # a column of the locations
    renamed = table.rename_columns([*table.column_names[:-1], "name"])
    with pytest.raises(ValueError, match="also a column of the locations"):
        TableReader(renamed, keep=["name"]).with_locations(STATIONS).to_table()
    # a property of the shapes
    collection = {
        "type": "FeatureCollection",
        "features": [{"type": "Feature", "properties": {"name": "s"}, "geometry": box(0.5, 50.5, 3.5, 52.5)}],
    }
    with pytest.raises(ValueError, match="also a column of the locations / shapes"):
        TableReader(renamed, keep=["name"]).with_shapes(collection, properties=["name"]).to_table()


def test_keep_carries_columns_into_get_data_and_to_table():
    table = long_table(site=sited)
    reader = TableReader(table, keep=["site", "point"]).where(variable="t", step=0)
    data = next(iter(reader)).get_data()
    assert data.column_names == ["Latitudes", "Longitudes", "Values", "site", "point"]
    assert data["site"].to_pylist() == [f"s{i}" for i in range(20)]
    out = reader.to_table()
    assert out.column_names[-5:] == ["Latitudes", "Longitudes", "Values", "site", "point"]
    # no keep: nothing carried (the default)
    assert "site" not in TableReader(table).to_table().column_names


def test_keep_carries_the_column_of_the_matched_grid_point_into_locations():
    table = long_table(site=sited)
    lat, lon = grid()
    point_of = {(a, b): i for i, (a, b) in enumerate(zip(lat, lon))}
    reader = TableReader(table, keep=["site", "point"]).where(variable="t", step=0).with_locations(STATIONS)
    out = reader.to_table()
    assert out.column_names[-2:] == ["site", "point"]
    assert out.num_rows == 3
    for row in out.to_pylist():
        point = point_of[(row["nearestlatitude"], row["nearestlongitude"])]
        assert row["point"] == point and row["site"] == f"s{point}"


@pytest.mark.parametrize("options", [{"neighbours": 3}, {"nearest": "valid"}, {"nearest": "valid", "neighbours": 2}])
def test_keep_carries_each_neighbours_own_point(options):
    table = long_table(site=sited)
    lat, lon = grid()
    point_of = {(a, b): i for i, (a, b) in enumerate(zip(lat, lon))}
    # a missing value in the middle of the grid: nearest="valid" skips it, a rank keeps the row
    values = table["Values"].to_pylist()
    for i in (6, 7, 12):
        values[i] = None
    table = table.set_column(table.schema.get_field_index("Values"), "Values", pa.array(values, pa.float64()))
    reader = TableReader(table, keep=["point"]).where(variable="t", step=0).with_locations(STATIONS, **options)
    out = reader.to_table()
    assert out.column_names[-1] == "point"
    if options.get("neighbours", 1) > 1:
        assert out.column_names[-2] == "rank"
    assert out.num_rows > 0
    found = 0
    for row in out.to_pylist():
        if row["nearestlatitude"] is None:  # no valid point within 75 km: a row with nulls, nothing to carry
            assert row["point"] is None
            continue
        found += 1
        assert row["point"] == point_of[(row["nearestlatitude"], row["nearestlongitude"])]
        if options.get("nearest") == "valid":
            assert row["value"] is not None
    assert found > 0


def test_keep_is_null_where_a_location_finds_no_point():
    table = long_table(site=sited)
    far = pa.table({"name": ["far", "a"], "lat": [50.5, 50.0], "lon": [0.5, 0.0]})
    out = TableReader(table, keep=["site"]).where(variable="t", step=0).with_locations(far, neighbours=2, max_distance=1.0).to_table()
    rows = out.to_pylist()
    nothing = [r for r in rows if r["name"] == "far"]
    assert len(nothing) == 1 and nothing[0]["site"] is None and nothing[0]["nearestlatitude"] is None
    assert [r["site"] for r in rows if r["name"] == "a"][0] == "s0"


def test_keep_in_shapes():
    table = long_table(site=sited)
    out = TableReader(table, keep=["site"]).where(variable="t", step=0).with_shapes(SHAPES).to_table()
    assert out.column_names[-2:] == ["value", "site"] or out.column_names[-1] == "site"
    lat, lon = grid()
    point_of = {(a, b): i for i, (a, b) in enumerate(zip(lat, lon))}
    for row in out.to_pylist():
        assert row["site"] == f"s{point_of[(row['latitude'], row['longitude'])]}"
    cells = TableReader(table, keep=["site"]).where(variable="t", step=0).with_shapes(SHAPES, cells="fraction").to_table()
    assert cells.column_names[-1] == "site" and "fraction" in cells.column_names


def test_keep_with_idw_is_rejected_and_changes_nothing():
    table = long_table(site=sited)
    reader = TableReader(table, keep=["site"])
    with pytest.raises(ValueError, match="keep= can not be used with interpolate='idw'"):
        reader.with_locations(STATIONS, neighbours=4, interpolate="idw")
    assert reader.to_table().num_rows == 80  # still the whole grid: nothing was set


def test_keep_after_local_time_columns_and_in_an_empty_result():
    pytest.importorskip("tzfpy")
    table = long_table(site=sited)
    reader = TableReader(table, keep=["site"]).where(variable="t", step=0).with_locations(STATIONS, local_time=True)
    out = reader.to_table()
    assert out.column_names[-3:] == ["site", "timezone", "local_datetime"]
    none = TableReader(table, keep=["site"]).where(variable="x").with_locations(STATIONS, local_time=True).to_table()
    assert none.schema.names == out.schema.names


def test_keep_works_with_both_namings_and_the_file_longitudes():
    table = long_table(site=sited)
    out = TableReader(table, keep=["site"], names="v1", longitudes="both").where(variable="t", step=0).to_table()
    assert out.column_names[-5:] == ["latitude", "longitude", "file_longitude", "value", "site"] or "site" in out.column_names
    assert "site" in out.column_names


def test_keep_of_a_real_export(tmp_path):
    from pathlib import Path

    grib = Path(__file__).resolve().parent / "ecmwfaifs6h.grib"
    table = GribReader(str(grib)).to_table().append_column("origin", pa.array(["aifs"] * GribReader(str(grib)).to_table().num_rows))
    out = TableReader(table, keep=["origin"]).where(variable="2t").to_table()
    assert set(out["origin"].to_pylist()) == {"aifs"}
    assert out.num_rows == table.filter(pc.equal(table["shortName"], "2t")).num_rows
