"""`scan_grib` and `grib_dataset` over several files: the rows are those of the files one after another, and a file is
opened, read and decoded only when a query needs it."""

import random
import shutil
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
LAMBERT = HERE / "lambert_small.grib2"
LOCATIONS = pa.table({"lat": [59.9, 58.2, 58.9], "lon": [10.7, 8.0, 5.7], "name": ["a", "b", "c"]})
REGION = {"type": "Polygon", "coordinates": [[[4, 58], [12, 58], [12, 62], [4, 62], [4, 58]]]}
CONFIGURATIONS = {
    "grid": lambda r: r,
    "where": lambda r: r.where(variable=["10u", "2t"]),
    "locations": lambda r: r.with_locations(LOCATIONS),
    "neighbours": lambda r: r.with_locations(LOCATIONS, neighbours=3),
    "shapes": lambda r: r.with_shapes(REGION),
    "h3": lambda r: r.with_h3(["831f8dfffffffff", "830998fffffffff"]),
}


def plain(table):
    schema = pa.schema([pa.field(f.name, _scan._plain(f.type)) for f in table.schema])
    return table.cast(schema)


def each(files, configure=lambda r: r, **options):
    """What the scan of ``files`` should give, as polars, with the file in the column ``file``."""
    tables = []
    for file in files:
        table = pl.from_arrow(plain(configure(GribReader(file)).to_table(**options)))
        tables.append(table.with_columns(pl.lit(str(file)).alias("file")))
    return pl.concat(tables)


def same(got, expected):
    got = pl.from_arrow(got) if isinstance(got, pa.Table) else got
    assert got.schema == expected.schema
    assert got.equals(expected, null_equal=True)


@pytest.fixture
def spy(monkeypatch):
    """The names of the files whose headers were read, and of those of the decoded messages."""

    class Spy:
        indexed, decoded = [], []

    Spy.indexed, Spy.decoded = [], []
    read, decode = _scan._Scan._read_index, _scan._Scan._decode

    def spy_read(self, file):
        Spy.indexed.append(Path(file.path).name)
        return read(self, file)

    def spy_decode(self, index, row):
        Spy.decoded.append(Path(index.file.path).name)
        return decode(self, index, row)

    monkeypatch.setattr(_scan._Scan, "_read_index", spy_read)
    monkeypatch.setattr(_scan._Scan, "_decode", spy_decode)
    return Spy


@pytest.fixture
def steps(tmp_path):
    """A forecast with a file for each step, and the index files which lie next to them."""
    for number in range(40):
        shutil.copy(LAMBERT, tmp_path / f"gfs.f{number:03}")
        (tmp_path / f"gfs.f{number:03}.idx").write_text("1:0:d=2024010100:TMP:surface:anl:\n")
    return tmp_path


@pytest.mark.parametrize("configuration", CONFIGURATIONS)
@pytest.mark.parametrize("options", [{}, {"identity_columns": True, "longitudes": "both"}])
def test_the_rows_are_those_of_each_file(configuration, options):
    files, configure = [MULTI, LAMBERT, MULTI], CONFIGURATIONS[configuration]
    expected = each(files, configure, **options)
    assert expected.height > 0
    options = {**options, "configure": configure}
    same(gta.scan_grib(files, include_file_paths="file", **options).collect(), expected)
    same(gta.grib_dataset(files, include_file_paths="file", **options).to_table(), expected)
    same(gta.scan_grib(files, **options).collect(), expected.drop("file"))
    # the readers of the caller, each with its own lookups
    readers = [configure(GribReader(file)) for file in files]
    options.pop("configure")
    same(gta.scan_grib(readers, include_file_paths="file", **options).collect(), expected)


@pytest.mark.parametrize("seed", range(30))
def test_random_filters(seed):
    rng = random.Random(seed)
    files = [MULTI, LAMBERT, MULTI]
    expected = each(files)

    def condition(depth):
        if depth:
            (a, x), (b, y) = condition(depth - 1), condition(depth - 1)
            return (a | b, x | y) if rng.random() < 0.5 else (a & b, x & y)
        name = rng.choice(["file", "file", "shortName", "step", "message_id", "Latitudes"])
        value = expected[name][rng.randrange(expected.height)]
        if rng.random() < 0.3:
            return pl.col(name) != value, pc.field(name) != value
        return pl.col(name) == value, pc.field(name) == value

    for_polars, for_arrow = condition(rng.randrange(3))
    wanted = expected.filter(for_polars)
    same(gta.scan_grib(files, include_file_paths="file").filter(for_polars).collect(), wanted)
    same(gta.grib_dataset(files, include_file_paths="file").to_table(filter=for_arrow), wanted)


def test_a_pattern(steps, spy):
    pattern = str(steps / "gfs.f*")
    frame = gta.scan_grib(pattern, include_file_paths="file")
    assert spy.indexed == []
    names = [Path(p).name for p in frame.select("file").unique(maintain_order=True).collect()["file"]]
    assert names == [f"gfs.f{n:03}" for n in range(40)]  # in order, without the index files
    assert sorted(spy.indexed) == names and spy.decoded == []
    frame.select(pl.len()).collect()
    assert len(spy.indexed) == 40  # once
    same(gta.scan_grib(Path(pattern)).collect(), gta.scan_grib(sorted(steps.glob("gfs.f???"))).collect())
    with pytest.raises(FileNotFoundError, match="no files match"):
        gta.scan_grib(str(steps / "hrrr*"))


def test_a_file_named_like_a_pattern(tmp_path):
    path = tmp_path / "a[1].grib"
    shutil.copy(LAMBERT, path)
    same(gta.scan_grib(path).collect(), each([path]).drop("file"))
    same(gta.scan_grib([path, path]).collect(), each([path, path]).drop("file"))


def test_a_filter_on_the_file_leaves_the_others_unread(steps, spy):
    pattern, wanted = str(steps / "gfs.f*"), str(steps / "gfs.f007")
    got = gta.scan_grib(pattern, include_file_paths="file").filter(
        pl.col("file").str.ends_with("f007"), pl.col("message_id") == 1, pl.col("Values").is_not_null()
    )
    assert set(got.collect()["file"]) == {wanted}
    assert spy.indexed == spy.decoded == ["gfs.f007"]
    spy.indexed.clear(), spy.decoded.clear()
    dataset = gta.grib_dataset(pattern, include_file_paths="file")
    table = dataset.to_table(filter=(pc.field("file") == wanted) & (pc.field("message_id") == 1))
    assert table.num_rows > 0 and spy.indexed == spy.decoded == ["gfs.f007"]


def test_duckdb_filters_on_the_file(steps, spy):
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.register("forecast", gta.grib_dataset(str(steps / "gfs.f*"), include_file_paths="file"))
    wanted = str(steps / "gfs.f007")
    got = con.execute("select count(*), min(file), max(file) from forecast where file = ?", [wanted]).fetchone()
    assert got == (GribReader(wanted).to_table().num_rows, wanted, wanted)
    assert spy.indexed == ["gfs.f007"] and spy.decoded == []


def test_a_limit_reads_few_files(steps, spy):
    frame = gta.scan_grib(str(steps / "gfs.f*"), max_workers=4)
    assert frame.head(5).collect().height == 5
    assert len(spy.indexed) <= 3 and len(spy.decoded) <= 3


@pytest.mark.parametrize("workers", [1, 8])
def test_few_files_are_open_at_once(steps, monkeypatch, workers):
    monkeypatch.setattr(_scan, "_MAX_OPEN", 3)
    files = sorted(steps.glob("gfs.f???"))
    expected = each(files).drop("file")
    dataset = gta.grib_dataset(files, max_workers=workers)
    for _ in range(2):
        same(dataset.to_table(), expected)
        assert len(dataset._scan._opened) == 3


def test_the_files_share_the_nearest_points(steps):
    calls = []

    def configure(reader):
        calls.append(reader)
        return reader.with_locations(pa.table({"lat": [40.0], "lon": [-100.0]}), nearest="cell")

    dataset = gta.grib_dataset([NORWAY, *sorted(steps.glob("gfs.f???")), NORWAY], configure=configure)
    dataset.to_table()
    scan = dataset._scan
    assert len(calls) == 1  # before the two below
    grids = 0
    for file in (NORWAY, LAMBERT):
        one = configure(GribReader(file))
        one.to_table()
        grids += one._core.locationCacheSize()
    assert {reader._core.locationCacheSize() for reader in scan._opened.values()} == {grids}
    # and go their own way when the configuration of one changes
    first, second = list(scan._opened.values())[:2]
    first.with_locations(LOCATIONS)
    assert first._core.locationCacheSize() == 0 and second._core.locationCacheSize() == grids
    assert second._passthrough and not first._passthrough


def test_memory_and_readers_mix():
    data = MULTI.read_bytes()
    readers = [data, LAMBERT, GribReader.from_bytes(data)]
    got = gta.scan_grib(readers, include_file_paths="file").collect()
    expected = each([MULTI, LAMBERT, MULTI])
    same(got.drop("file"), expected.drop("file"))
    assert got["file"].unique().sort().to_list() == [None, str(LAMBERT)]
    unnamed = gta.scan_grib(readers, include_file_paths="file").filter(pl.col("file").is_null()).collect()
    same(unnamed.drop("file"), each([MULTI, MULTI]).drop("file"))


def test_one_file_takes_the_options_too():
    expected = each([NORWAY], CONFIGURATIONS["locations"])
    options = {"include_file_paths": "file", "configure": CONFIGURATIONS["locations"]}
    same(gta.scan_grib(NORWAY, **options).collect(), expected)
    same(gta.grib_dataset([NORWAY], **options).to_table(), expected)


def test_variable_names_warn_once(recwarn):
    frame = gta.scan_grib([NORWAY, NORWAY, MULTI], variable_names="canonical")
    frame.collect()
    told = [str(w.message) for w in recwarn if "variable_names=" in str(w.message)]
    assert sum(message.count("10fg") for message in told) == 1  # each variable once


def test_a_changed_or_deleted_file(steps, monkeypatch):
    monkeypatch.setattr(_scan, "_MAX_OPEN", 1)
    files = sorted(steps.glob("gfs.f???"))[:3]
    frame = gta.scan_grib(files)
    frame.collect()
    shutil.copy(MULTI, files[1])
    with pytest.raises(Exception, match="was changed"):
        frame.collect()
    files[1].unlink()
    with pytest.raises(Exception, match="gfs.f001"):
        frame.collect()


def test_errors(tmp_path):
    with pytest.raises(ValueError, match="no files"):
        gta.scan_grib([])
    with pytest.raises(gta.NoSuchGribFileException):
        gta.scan_grib([MULTI, "missing.grib"])
    with pytest.raises(ValueError, match="from_url"):
        gta.grib_dataset([MULTI, "https://example.com/gfs.grib2"])
    with pytest.raises(TypeError, match="GribReader"):
        gta.grib_dataset([MULTI, 12])
    with pytest.raises(ValueError, match="configure a GribReader"):
        gta.scan_grib([MULTI, GribReader(MULTI)], configure=lambda r: r)
    with pytest.raises(TypeError, match="return the reader"):
        gta.scan_grib([MULTI], configure=lambda r: None)
    with pytest.raises(ValueError, match="with_derived"):
        gta.scan_grib([MULTI], configure=lambda r: r.with_derived(gta.deaccumulated("tp")))
    with pytest.raises(ValueError, match="same columns"):
        gta.scan_grib([GribReader(MULTI), GribReader(MULTI).with_locations(LOCATIONS)])
    with pytest.raises(ValueError, match="already a column"):
        gta.scan_grib([MULTI], include_file_paths="step")
    assert "3 files" in repr(gta.grib_dataset([MULTI] * 3))
