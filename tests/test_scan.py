"""`scan_grib` (polars) and `grib_dataset` (DuckDB, pyarrow): the rows are those of `to_table` with the filter applied
afterwards, and the filter decides which messages are decoded."""

import datetime
import os
import pickle
import random
import shutil
import threading
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pytest

import gribtoarrow as gta
from gribtoarrow import GribReader, _scan

pytest.importorskip("polars.io.plugins")
HERE = Path(__file__).parent
MULTI = HERE / "multi_version_multi_grids.grib"  # 12 messages, GRIB1 and GRIB2, several grids
NORWAY = HERE / "norway.grb"  # 510 messages, 67 of them 10u
MASKED = HERE / "windows_masked.grib2"
# a and b are on grids of NORWAY: a on that of the gusts, b on that of 10u and 10v; d is on none
LOCATIONS = pa.table({"lat": [59.9, 58.2, 58.9, 10.0], "lon": [10.7, 8.0, 5.7, 100.0], "name": ["a", "b", "c", "d"]})

# GeoJSON: WKT would need shapely, which the wheel tests do not have
REGION = {"type": "Polygon", "coordinates": [[[4, 58], [12, 58], [12, 62], [4, 62], [4, 58]]]}


def plain(table):
    """Dictionary columns as strings, in one chunk, without metadata: what a scan gives."""
    schema = pa.schema([pa.field(f.name, _scan._plain(f.type)) for f in table.schema])
    return table.cast(schema).combine_chunks()


def same(got, expected):
    got, expected = plain(got), plain(expected)
    assert got.schema.equals(expected.schema)
    assert got.num_rows == expected.num_rows
    for name in got.column_names:
        # NaN is not equal to itself: compare the bits through polars, where it is
        assert pl.from_arrow(got.column(name)).equals(pl.from_arrow(expected.column(name)), null_equal=True), name


@pytest.fixture
def decoded(monkeypatch):
    """The ids of the messages decoded by scans."""
    ids = []
    original = _scan._Scan._decode

    def spy(self, index, row):
        ids.append(index.ids[row])
        return original(self, index, row)

    monkeypatch.setattr(_scan._Scan, "_decode", spy)
    return ids


# the rows ------------------------------------------------------------------------------------------------------------

CONFIGURATIONS = {
    "grid": lambda r: r,
    "where": lambda r: r.where(variable="10u"),
    "locations": lambda r: r.with_locations(LOCATIONS),
    "max_distance": lambda r: r.with_locations(LOCATIONS, max_distance=5.0),
    "neighbours": lambda r: r.with_locations(LOCATIONS, neighbours=3),
    "shapes": lambda r: r.with_shapes(REGION),
    "h3": lambda r: r.with_h3(["831f8dfffffffff", "830998fffffffff"]),
}


@pytest.mark.parametrize("configuration", CONFIGURATIONS)
@pytest.mark.parametrize("options", [{}, {"identity_columns": True}, {"names": "v1", "longitudes": "both"}, {"variable_names": "eccodes"}])
def test_everything_is_to_table(configuration, options):
    configure = CONFIGURATIONS[configuration]
    expected = configure(GribReader(MULTI)).to_table(**options)
    frame = gta.scan_grib(configure(GribReader(MULTI)), **options)
    same(frame.collect().to_arrow(), pl.from_arrow(plain(expected)).to_arrow())
    dataset = gta.grib_dataset(configure(GribReader(MULTI)), **options)
    same(dataset.to_table(), expected)
    assert dataset.schema.equals(plain(expected).schema)


@pytest.mark.parametrize("path", sorted(HERE.glob("*.gr*b*")) + sorted((HERE / "data").rglob("*.grib2")), ids=lambda p: p.name)
def test_every_file(path):
    if path.suffix == ".bz2" or path.stat().st_size > 20_000_000:
        pytest.skip("compressed or big")
    expected = GribReader(path).to_table()
    dataset = gta.grib_dataset(path)
    same(dataset.to_table(), expected)
    # from the headers alone: the number of rows and the message columns
    assert dataset.count_rows() == expected.num_rows
    columns = ["message_id", "shortName", "level", "datetime"]
    same(dataset.to_table(columns=columns), expected.select(columns))


def _random_filter(rng, table, depth):
    """The same random filter for polars and for pyarrow."""
    if depth and rng.random() < 0.7:
        (a, x), (b, y) = _random_filter(rng, table, depth - 1), _random_filter(rng, table, depth - 1)
        kind = rng.randrange(5)
        if kind == 0:
            return ~a, pc.invert(x)
        return (a | b, x | y) if kind < 3 else (a & b, x & y)
    name = rng.choice(["shortName", "step", "level", "parameterId", "datetime", "message_id", "Latitudes", "Values"])
    column, field = pl.col(name), pc.field(name)
    value = table.column(name)[rng.randrange(table.num_rows)]
    if not value.is_valid or rng.random() < 0.1:
        return (column.is_null(), field.is_null()) if rng.random() < 0.5 else (column.is_not_null(), field.is_valid())
    python = value.as_py()
    kind = rng.randrange(4)
    if kind == 0:
        return column == python, field == value
    if kind == 1:
        return column != python, field != value
    if kind == 2:
        return column >= python, field >= value
    return column.is_in([python]), field.isin(pa.array([python], value.type))


@pytest.mark.parametrize("path", [MULTI, MASKED], ids=lambda p: p.name)
@pytest.mark.parametrize("points", [False, True])
@pytest.mark.parametrize("seed", range(40))
def test_random_filters(path, points, seed):
    def reader():
        return GribReader(path).with_locations(LOCATIONS, max_distance=50.0) if points else GribReader(path)

    everything = plain(reader().to_table(names="legacy"))
    if points:
        everything = everything.rename_columns(
            [{"nearestlatitude": "Latitudes", "value": "Values"}.get(c, c) for c in everything.column_names]
        )
    if not everything.num_rows:
        pytest.skip("no location in the grid")
    polars_filter, arrow_filter = _random_filter(random.Random(seed), everything, 3)
    if points:  # write the filter with the names of the location results
        back = {"Latitudes": "nearestlatitude", "Values": "value"}
        lazy = gta.scan_grib(reader()).rename({v: k for k, v in back.items()})
        got = lazy.filter(polars_filter).collect()
        assert got.equals(pl.from_arrow(everything).filter(polars_filter), null_equal=True)
        return
    got = gta.scan_grib(reader()).filter(polars_filter).collect()
    assert got.equals(pl.from_arrow(everything).filter(polars_filter), null_equal=True)
    same(gta.grib_dataset(reader()).to_table(filter=arrow_filter), everything.filter(arrow_filter))


# what is decoded -----------------------------------------------------------------------------------------------------


def ids_where(**where):
    return [m.get_grib_message_id() for m in GribReader(NORWAY).where(**where)]


def test_polars_filter_decodes_only_the_messages_that_match(decoded):
    wanted = ids_where(variable="10u")
    got = gta.scan_grib(NORWAY).filter(pl.col("shortName") == "10u").select(pl.col("Values").mean()).collect().item()
    assert sorted(decoded) == wanted and 0 < len(wanted) < 510
    assert got == pytest.approx(pc.mean(GribReader(NORWAY).where(variable="10u").to_table()["Values"]).as_py())


def test_polars_mixed_conditions_still_skip_messages(decoded):
    frame = gta.scan_grib(NORWAY)
    frame.filter(pl.col("shortName") == "10u", pl.col("Latitudes") > 58, pl.col("Values") < 0).collect()
    assert sorted(decoded) == ids_where(variable="10u")
    decoded.clear()
    either = (pl.col("shortName") == "10u") | (pl.col("shortName").str.starts_with("10v"))
    frame.filter(either & (pl.col("Values") > 0)).collect()
    assert sorted(decoded) == ids_where(variable=["10u", "10v"])
    decoded.clear()
    frame.filter((pl.col("shortName") == "10u") | (pl.col("Values") > 1e9)).collect()
    assert len(decoded) == 510  # any message may have such a value


def test_arrow_filter_decodes_only_the_messages_that_match(decoded):
    dataset = gta.grib_dataset(NORWAY)
    dataset.to_table(filter=(pc.field("shortName") == "10u") & (pc.field("Values") < 0))
    assert sorted(decoded) == ids_where(variable="10u")


def test_message_columns_come_from_the_headers(decoded):
    frame = gta.scan_grib(NORWAY)
    names = frame.select("shortName", "level").unique().collect()
    assert set(names["shortName"]) == {m.get_short_name() for m in GribReader(NORWAY)}
    assert frame.select(pl.len()).collect().item() == gta.grib_dataset(NORWAY).count_rows() > 0
    assert decoded == []


def test_nothing_matches(decoded):
    got = gta.scan_grib(NORWAY).filter(pl.col("shortName") == "nope").collect()
    assert got.shape == (0, 11) and got.schema == gta.scan_grib(NORWAY).collect_schema()
    empty = gta.grib_dataset(NORWAY).to_table(filter=pc.field("step") < -5)
    assert empty.num_rows == 0 and empty.num_columns == 11
    assert decoded == []


def test_a_limit_stops_early(decoded):
    frame = gta.scan_grib(NORWAY, max_workers=4)
    assert frame.head(5).collect().height == 5
    assert len(decoded) <= 3
    several = frame.head(10_000).collect()
    assert several.equals(frame.collect().head(10_000))


def test_the_headers_are_read_once(monkeypatch):
    calls = []
    original = _scan._Scan._read_index
    monkeypatch.setattr(_scan._Scan, "_read_index", lambda self, file: calls.append(1) or original(self, file))
    frame = gta.scan_grib(MULTI)
    assert calls == []  # not before the first query
    for step in range(3):
        frame.filter(pl.col("step") == step).collect()
    assert len(calls) == 1


def test_variable_names_of_the_reader(decoded):
    """The setting of the reader applies, and a filter on the names is answered from the headers."""
    def reader():
        return GribReader(NORWAY, variable_names={"10u": "wind_x"})

    expected = plain(reader().to_table())
    wanted = ids_where(variable="10u")
    frame = gta.scan_grib(reader())
    assert frame.collect_schema().names() == expected.column_names
    got = frame.filter(pl.col("variable") == "wind_x").collect()
    assert sorted(decoded) == wanted
    assert got.equals(pl.from_arrow(expected).filter(pl.col("variable") == "wind_x"), null_equal=True)
    decoded.clear()
    dataset = gta.grib_dataset(reader())
    got = dataset.to_table(filter=(pc.field("variable") == "wind_x") & (pc.field("units") == "m s**-1"))
    assert sorted(decoded) == wanted
    same(got, expected.filter(pc.field("variable") == "wind_x"))
    decoded.clear()
    same(dataset.to_table(columns=["variable", "units"]), expected.select(["variable", "units"]))
    assert decoded == []
    # the argument wins over the setting
    assert gta.scan_grib(reader(), variable_names="off").collect_schema().names() == plain(GribReader(NORWAY).to_table()).column_names


@pytest.mark.filterwarnings("ignore:variable_names=")
def test_variable_names_units_of_converted_values_are_null():
    conversions = pa.table(
        {"parameterId": [165], "addition_value": [None], "subtraction_value": [1.0], "multiplication_value": [None],
         "division_value": [None], "ceiling_value": [None]},
        schema=pa.schema([("parameterId", pa.int64())] + [(f"{n}_value", pa.float64()) for n in
                         ("addition", "subtraction", "multiplication", "division", "ceiling")]),
    )  # fmt: skip

    def reader():
        return GribReader(NORWAY, variable_names="canonical").with_conversions(conversions).with_locations(LOCATIONS)

    expected = plain(reader().to_table())
    unknown = expected.filter(pc.field("units").is_null())
    assert 0 < unknown.num_rows < expected.num_rows
    same(gta.grib_dataset(reader()).to_table(), expected)
    same(gta.grib_dataset(reader()).to_table(filter=pc.field("units").is_null()), unknown)
    got = gta.scan_grib(reader()).filter(pl.col("units").is_null()).collect()
    assert got.equals(pl.from_arrow(unknown), null_equal=True)


def test_variable_names_warn_once(recwarn):
    dataset = gta.grib_dataset(NORWAY, variable_names="canonical")
    assert not recwarn  # not before the first query
    dataset.count_rows()
    dataset.to_table()
    told = [str(w.message) for w in recwarn if "variable_names=" in str(w.message)]
    assert len(told) == 1 and "10fg (paramId 49)" in told[0]
    recwarn.clear()
    GribReader(NORWAY).to_table(variable_names="canonical")
    assert told == [str(w.message) for w in recwarn if "variable_names=" in str(w.message)]


@pytest.mark.filterwarnings("ignore:variable_names=")
def test_variable_names_columns_are_recognised_later():
    """A table of a dataset keeps the mark by which `wind` etc. leave the two columns out of their result."""
    from gribtoarrow import _variables

    for columns in (None, ["variable", "units", "Values"]):
        table = gta.grib_dataset(NORWAY, variable_names="eccodes").to_table(columns=columns)
        assert "variable" in table.column_names and "variable" not in _variables.strip(table).column_names


def test_variable_names_and_a_column_of_the_user():
    locations = LOCATIONS.append_column("variable", pa.array(["p", "q", "r", "s"]))
    with pytest.raises(ValueError, match="already has a column 'variable'"):
        gta.scan_grib(GribReader(NORWAY).with_locations(locations), variable_names="noaa")


# DuckDB --------------------------------------------------------------------------------------------------------------


def test_duckdb_pushes_the_filter_down(decoded):
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.register("forecast", gta.grib_dataset(NORWAY))
    expected = pc.mean(GribReader(NORWAY).where(variable="10u").to_table()["Values"]).as_py()
    got = con.execute("select avg(Values) from forecast where shortName = '10u'").fetchone()[0]
    assert got == pytest.approx(expected)
    assert sorted(decoded) == ids_where(variable="10u")
    decoded.clear()
    con.execute("select avg(Values) from forecast where shortName in ('10u', '10v') and Latitudes > 58").fetchone()
    assert sorted(decoded) == ids_where(variable=["10u", "10v"])
    decoded.clear()
    assert con.execute("select count(*) from forecast").fetchone()[0] == gta.grib_dataset(NORWAY).count_rows()
    con.execute("select distinct shortName, level from forecast").fetchall()
    assert decoded == []


@pytest.mark.parametrize(
    "where",
    [
        "shortName = '10u' and Values > 1",
        "shortName <> '10u'",
        "shortName like '1%'",
        "step between 0 and 3 or Latitudes > 60",
        "level is null",
        "datetime >= timestamp '2024-03-15 03:00:00' and Values is not null",
        "message_id in (1, 3, 5) and Longitudes < 0",
        "not (shortName = '10u' and Latitudes > 60)",
    ],
)
def test_duckdb_gives_the_rows_of_to_table(where):
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.register("lazy", gta.grib_dataset(MULTI))
    con.register("eager", plain(GribReader(MULTI).to_table()))
    query = "select count(*), sum(Values), min(Latitudes), max(message_id) from {} where " + where
    got, expected = con.execute(query.format("lazy")).fetchone(), con.execute(query.format("eager")).fetchone()
    assert got == pytest.approx(expected)


def test_duckdb_joins_a_dataset_with_itself():
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.register("f", gta.grib_dataset(GribReader(NORWAY).with_locations(LOCATIONS)))
    query = """select count(*) from f u join f v using (datetime, name, level)
               where u.shortName = '10u' and v.shortName = '10v'"""
    table = pl.from_arrow(plain(GribReader(NORWAY).with_locations(LOCATIONS).to_table()))
    u, v = (table.filter(pl.col("shortName") == n) for n in ("10u", "10v"))
    expected = u.join(v, on=["datetime", "name", "level"]).height
    assert con.execute(query).fetchone()[0] == expected > 0


# the source ----------------------------------------------------------------------------------------------------------


def test_bytes():
    expected = GribReader(MULTI).to_table()
    data = MULTI.read_bytes()
    same(gta.grib_dataset(data).to_table(), expected)
    got = gta.scan_grib(GribReader.from_bytes(data)).filter(pl.col("message_id") == 7).collect()
    assert got.equals(pl.from_arrow(plain(expected)).filter(pl.col("message_id") == 7))


def test_a_reader_being_iterated_is_not_disturbed():
    reader = GribReader(MULTI)
    everything = [m.get_grib_message_id() for m in GribReader(MULTI)]
    iteration = iter(reader)
    seen = [next(iteration).get_grib_message_id() for _ in range(3)]
    frame = gta.scan_grib(reader)
    assert frame.select("message_id").unique().collect().height == len(everything)
    frame.filter(pl.col("message_id") == 1).collect()
    assert seen + [m.get_grib_message_id() for m in iteration] == everything


def test_scans_of_one_frame_in_several_threads():
    frame = gta.scan_grib(MULTI, max_workers=2)
    expected = frame.collect()
    results, errors = [], []

    def query():
        try:
            results.append(frame.collect())
        except Exception as error:
            errors.append(error)

    threads = [threading.Thread(target=query) for _ in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert not errors and len(results) == 6 and all(r.equals(expected, null_equal=True) for r in results)


def test_pass_through_columns_named_as_message_columns():
    """``step`` is the user's column here: a filter on it says nothing about the message."""
    locations = LOCATIONS.append_column("step", pa.array([100, 200, 300, 400]))
    expected = pl.from_arrow(plain(GribReader(NORWAY).with_locations(locations).to_table()))
    got = gta.scan_grib(GribReader(NORWAY).with_locations(locations)).filter(pl.col("step") == 200).collect()
    assert got.height > 0 and got.equals(expected.filter(pl.col("step") == 200), null_equal=True)
    table = gta.grib_dataset(GribReader(NORWAY).with_locations(locations)).to_table(filter=pc.field("step") == 200)
    assert table.num_rows == got.height


def test_a_changed_file_is_refused(tmp_path):
    path = tmp_path / "copy.grib"
    shutil.copy(MULTI, path)
    frame = gta.scan_grib(path)
    frame.head(1).collect()
    later = datetime.datetime.now().timestamp() + 100
    os.utime(path, (later, later))
    with pytest.raises(Exception, match="was changed"):
        frame.collect()


def test_errors():
    with pytest.raises(ValueError, match="from_url"):
        gta.scan_grib("https://example.com/gfs.grib2")
    with pytest.raises(TypeError, match="GribReader"):
        gta.grib_dataset(12)
    with pytest.raises(ValueError, match="max_workers"):
        gta.grib_dataset(MULTI, max_workers=0)
    with pytest.raises(gta.NoSuchGribFileException):
        gta.scan_grib("missing.grib")
    with pytest.raises(ValueError, match="with_derived"):
        gta.scan_grib(GribReader(MULTI).with_derived(gta.deaccumulated("tp")))
    dataset = gta.grib_dataset(MULTI)
    with pytest.raises(KeyError, match="nope"):
        dataset.to_table(columns=["nope"])
    with pytest.raises(pa.ArrowInvalid, match="nope"):
        dataset.to_table(filter=pc.field("nope") == 1)


def test_the_rest_of_the_dataset_interface(decoded):
    dataset = gta.grib_dataset(MULTI)
    everything = plain(GribReader(MULTI).to_table())
    assert "GribDataset" in repr(dataset)
    same(dataset.head(7), everything.slice(0, 7))
    same(dataset.take(pa.array([5, 1])), everything.take(pa.array([5, 1])))
    assert dataset.to_table(columns=[]).num_rows == everything.num_rows
    doubled = dataset.to_table(columns={"double": pc.field("Values") * 2})
    assert doubled.column_names == ["double"]
    assert sum(b.num_rows for b in dataset.to_batches(batch_size=1000)) == everything.num_rows
    for name in ("filter", "replace_schema", "get_fragments", "join", "join_asof", "sort_by"):
        with pytest.raises(NotImplementedError):
            getattr(dataset, name)()
    with pytest.raises(NotImplementedError):
        dataset.partition_expression
    with pytest.raises(TypeError, match="pickled"):
        pickle.dumps(dataset)
