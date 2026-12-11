"""``TableReader(variables=...)``: wide tables, one column per variable, with an explicit mapping from the user.

The main test: the wide table built from the long table of a multi-variable file gives the same fields and the same
results (``to_table``, ``with_locations``, ``with_shapes``) as the long table itself.
"""

import datetime
import random
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from gribtoarrow import GribReader, TableReader

HERE = Path(__file__).resolve().parent
GEP = HERE / "gep01.t00z.pgrb2a.0p50.f003"
VARIABLES = ("t", "u", "v")
LEVELS = (500.0, 850.0)


def box(lon0, lat0, lon1, lat1):
    return {"type": "Polygon", "coordinates": [[[lon0, lat0], [lon1, lat0], [lon1, lat1], [lon0, lat1], [lon0, lat0]]]}


@pytest.fixture(scope="module")
def long():
    """The long table of three variables at two levels of a global 0.5 degree grid, in file order."""
    reader = GribReader(str(GEP)).where(variable=list(VARIABLES), level=list(LEVELS), level_type="isobaricInhPa")
    return reader.to_table()


def pivot(long: pa.Table) -> tuple[pa.Table, dict[str, dict]]:
    """The wide table of the long one: the rows of a level (the identifying columns and the grid) once, then one column
    per variable. Also the mapping of the columns to the variables (with their parameter ids)."""
    names = ("level", "typeOfLevel", "step", "startStep", "datetime", "Latitudes", "Longitudes")
    parts = []
    parameter = {}
    for level in LEVELS:
        columns = {}
        for variable in VARIABLES:
            mask = pc.and_(pc.equal(long["shortName"], variable), pc.equal(long["level"], level))
            rows = long.filter(mask)
            parameter[variable] = rows["parameterId"][0].as_py()
            if not columns:
                columns = {name: rows[name] for name in names}
            columns[variable] = rows["Values"]
        parts.append(pa.table(columns))
    wide = pa.concat_tables(parts)
    return wide, {v: {"variable": v, "parameter_id": parameter[v]} for v in VARIABLES}


@pytest.fixture(scope="module")
def wide(long):
    return pivot(long)


def locations(n=120, seed=5):
    rng = random.Random(seed)
    return pa.table(
        {
            "name": [f"p{i}" for i in range(n)],
            "lat": [rng.uniform(-60, 60) for _ in range(n)],
            "lon": [rng.uniform(-170, 170) for _ in range(n)],
        }
    )


def without_id(table: pa.Table) -> pa.Table:
    return table.drop_columns(["message_id"])


def test_a_wide_table_has_the_fields_of_the_long_one(long, wide):
    table, mapping = wide
    long_reader = TableReader(long)
    reader = TableReader(table, variables=mapping)
    assert len(reader) == len(long_reader) == len(VARIABLES) * len(LEVELS)
    for a, b in zip(long_reader, reader):
        assert (a.variable, a.parameter_id, a.level, a.level_type, a.step, a.start_step, a.valid_time) == (
            b.variable, b.parameter_id, b.level, b.level_type, b.step, b.start_step, b.valid_time,
        )
        assert a.grid_id == b.grid_id
        assert a.get_data().equals(b.get_data())


def test_to_table_of_wide_equals_to_table_of_long(long, wide):
    table, mapping = wide
    got = TableReader(table, variables=mapping).to_table()
    expected = TableReader(long).to_table()
    assert got.schema.equals(expected.schema)
    assert without_id(got).equals(without_id(expected))
    assert pc.unique(got["message_id"]).to_pylist() == list(range(6))  # the position: the table has no message ids


@pytest.mark.parametrize(
    "options",
    [{}, {"nearest": "valid"}, {"neighbours": 4}, {"neighbours": 4, "interpolate": "idw"}, {"max_distance": 30.0}],
    ids=["default", "valid", "neighbours", "idw", "max_distance"],
)
def test_locations_of_wide_equal_those_of_long(long, wide, options):
    table, mapping = wide
    places = locations()
    got = TableReader(table, variables=mapping).with_locations(places, **options).to_table()
    expected = TableReader(long).with_locations(places, **options).to_table()
    assert got.schema.equals(expected.schema)
    assert without_id(got).equals(without_id(expected))


@pytest.mark.parametrize("cells", ["centre", "touched", "fraction"])
def test_shapes_of_wide_equal_those_of_long(long, wide, cells):
    table, mapping = wide
    shapes = {"a": box(-20, 30, 30, 60), "b": box(100, -40, 140, 10)}
    got = TableReader(table, variables=mapping).with_shapes(shapes, cells=cells).to_table()
    expected = TableReader(long).with_shapes(shapes, cells=cells).to_table()
    assert got.schema.equals(expected.schema)
    assert without_id(got).equals(without_id(expected))


def test_where_selects_the_fields_of_a_mapped_column(long, wide):
    table, mapping = wide
    reader = TableReader(table, variables=mapping).where(variable="u", level=850.0)
    out = reader.to_table()
    assert set(out["shortName"].to_pylist()) == {"u"} and set(out["level"].to_pylist()) == {850.0}
    assert out.num_rows == long.filter(pc.and_(pc.equal(long["shortName"], "u"), pc.equal(long["level"], 850.0))).num_rows
    assert out["Values"].equals(
        long.filter(pc.and_(pc.equal(long["shortName"], "u"), pc.equal(long["level"], 850.0)))["Values"]
    )
    assert reader.columns_read is not None and "u" in reader.columns_read


# ---- small synthetic tables ---------------------------------------------------------------------------------------------

LAT = [50.0, 51.0, 52.0]
LON = [0.0, 1.0, 2.0, 3.0]


def small(**extra):
    lat = [a for a in LAT for _ in LON]
    lon = [b for _ in LAT for b in LON]
    n = len(lat)
    table = pa.table(
        {
            "Latitudes": lat,
            "Longitudes": lon,
            "t2m": [280.0 + i for i in range(n)],
            "wind": pa.array([float(i) for i in range(n)], pa.float32()),
            "count": pa.array(range(n), pa.int64()),
            "note": ["x"] * n,
        }
    )
    for name, column in extra.items():
        table = table.append_column(name, column)
    return table


def test_a_string_maps_a_column_to_a_variable_name():
    reader = TableReader(small(), variables={"t2m": "2t", "wind": "10si"})
    assert len(reader) == 2
    assert [f.variable for f in reader] == ["2t", "10si"]
    out = reader.to_table()
    assert out["shortName"].to_pylist()[:1] == ["2t"] and out["shortName"].to_pylist()[-1] == "10si"
    assert out["Values"].to_pylist()[:3] == [280.0, 281.0, 282.0]
    # the float32 column is read as float64
    assert out.schema.field("Values").type == pa.float64()


def test_a_dict_gives_the_metadata_of_the_field():
    mapping = {"t2m": {"variable": "2t", "level": 2, "level_type": "heightAboveGround", "units": "K", "step": 6}}
    reader = TableReader(small(), variables=mapping)
    (field,) = list(reader)
    assert (field.variable, field.level, field.level_type, field.units, field.step) == ("2t", 2.0, "heightAboveGround", "K", 6)
    out = reader.to_table()
    assert out["typeOfLevel"].to_pylist()[0] == "heightAboveGround" and out["step"].to_pylist()[0] == 6
    assert out["level"].to_pylist()[0] == 2
    # names of either style are accepted for the roles
    again = TableReader(small(), variables={"t2m": {"typeOfLevel": "surface", "parameterId": 167}})
    (field,) = list(again)
    assert field.level_type == "surface" and field.parameter_id == 167 and field.variable == "t2m"  # the column's name


def test_the_mapping_gives_a_role_the_table_lacks_to_where_and_local_time():
    mapping = {"t2m": {"variable": "2t", "level": 2, "valid_time": datetime.datetime(2024, 1, 1)}}
    reader = TableReader(small(), variables=mapping).where(level=2, variable="2t")
    assert len(list(reader)) == 1
    assert len(list(TableReader(small(), variables=mapping).where(level=3))) == 0
    assert reader.check().ok
    # a role no mapping gives, and the table lacks
    with pytest.raises(ValueError, match=r"where\(step=...\) needs a step column"):
        TableReader(small(), variables=mapping).where(step=1)


def test_the_mapping_gives_the_valid_time_local_time_needs():
    pytest.importorskip("tzfpy")
    places = pa.table({"lat": [51.5], "lon": [0.1]})
    with pytest.raises(ValueError, match=r"local_time=True\) needs a valid time column"):
        TableReader(small(), variables={"t2m": "2t"}).with_locations(places, local_time=True)
    mapping = {"t2m": {"variable": "2t", "valid_time": datetime.datetime(2024, 7, 1, 12)}}
    out = TableReader(small(), variables=mapping).with_locations(places, local_time=True).to_table()
    assert out["timezone"].to_pylist() == ["Europe/London"]
    assert out["local_datetime"].to_pylist() == [datetime.datetime(2024, 7, 1, 13)]


def test_unmapped_columns_are_not_variables_and_are_not_read():
    reader = TableReader(small(), variables={"t2m": "2t"})
    reader.to_table()
    assert reader.columns_read == ["Latitudes", "Longitudes", "t2m"]
    assert len(reader) == 1


def test_identifying_columns_split_the_fields_as_in_a_long_table():
    steps = pa.array([0] * 6 + [3] * 6)
    reader = TableReader(small(step=steps), variables={"t2m": "2t", "wind": "10si"})
    assert len(reader) == 4
    assert [(f.variable, f.step) for f in reader] == [("2t", 0), ("10si", 0), ("2t", 3), ("10si", 3)]
    assert sorted(set(reader.where(step=3, variable="10si").to_table()["step"].to_pylist())) == [3]


def test_wide_input_with_keep_and_check():
    reader = TableReader(small(), variables={"t2m": "2t", "wind": "10si"}, keep=["note"])
    out = reader.where(variable="2t").with_locations(pa.table({"lat": [50.2], "lon": [0.1]})).to_table()
    assert out.column_names[-2:] == ["value", "note"] and out["note"].to_pylist() == ["x"]
    assert out["value"].to_pylist() == [280.0]
    report = reader.check()
    assert report.ok
    found = {(r.operation, r.role): r.found for r in report.rows}
    assert found[("where(variable=...)", "variable")] == "variables="
    assert "variables=" in repr(report)
    # keep with idw is as ambiguous as in a long table
    with pytest.raises(ValueError, match="can not be used with interpolate"):
        TableReader(small(), variables={"t2m": "2t"}, keep=["note"]).with_locations(
            pa.table({"lat": [50.2], "lon": [0.1]}), neighbours=3, interpolate="idw"
        )


def test_a_wide_table_of_a_mapping_without_a_value_column_works_with_locations_and_shapes():
    table = small()
    mapping = {"t2m": "2t", "wind": "10si"}
    located = TableReader(table, variables=mapping).with_locations(pa.table({"lat": [50.2, 51.9], "lon": [0.1, 2.8]})).to_table()
    assert located.num_rows == 4 and set(located["shortName"].to_pylist()) == {"2t", "10si"}
    shaped = TableReader(table, variables=mapping).with_shapes({"s": box(0.5, 50.5, 2.5, 51.5)}).to_table()
    assert shaped.num_rows > 0


# ---- errors ---------------------------------------------------------------------------------------------------------------


def test_a_mapped_column_must_exist_and_be_numeric():
    with pytest.raises(ValueError) as error:
        TableReader(small(), variables={"nope": "x", "other": "y", "t2m": "2t"})
    assert "variables=['nope']" in str(error.value) and "variables=['other']" in str(error.value)
    with pytest.raises(ValueError, match="'note'.*numeric"):
        TableReader(small(), variables={"note": "x"})


def test_a_value_column_and_a_mapping_are_ambiguous():
    long_like = small().append_column("Values", pa.array([1.0] * 12))
    with pytest.raises(ValueError, match="ambiguous"):
        TableReader(long_like, variables={"t2m": "2t"})
    # dropping the column is the way out
    assert len(TableReader(long_like.drop_columns(["Values"]), variables={"t2m": "2t"})) == 1


def test_bad_mappings():
    with pytest.raises(ValueError, match="at least one"):
        TableReader(small(), variables={})
    with pytest.raises(TypeError, match="mapping"):
        TableReader(small(), variables=["t2m"])  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="'t2m'"):
        TableReader(small(), variables={"t2m": 5})  # type: ignore[dict-item]
    with pytest.raises(ValueError, match="unknown key 'colour'"):
        TableReader(small(), variables={"t2m": {"variable": "2t", "colour": "red"}})
    with pytest.raises(ValueError, match="grid coordinates|latitude"):
        TableReader(small().drop_columns(["Latitudes"]), variables={"t2m": "2t"})
    with pytest.raises(ValueError, match="maps"):
        TableReader(small(), variables={"t2m": "2t", "wind": "2t"})  # two columns, one variable and no other identity


def test_streams_and_parquet_sources_work_for_wide_tables(tmp_path):
    import pyarrow.parquet as pq

    table = small()
    pq.write_table(table, tmp_path / "w.parquet")
    from_file = TableReader(tmp_path / "w.parquet", variables={"t2m": "2t", "wind": "10si"})
    from_table = TableReader(table, variables={"t2m": "2t", "wind": "10si"})
    assert from_file.to_table().equals(from_table.to_table())
    assert from_file.columns_read == ["Latitudes", "Longitudes", "t2m", "wind"]
