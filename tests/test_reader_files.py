"""A reader of several files gives what a reader of one file with all their messages does."""

import os
import shutil
from pathlib import Path

import polars as pl
import pyarrow as pa
import pytest
from rangeserver import RangeServer, make_idx

import gribtoarrow as gta
from gribtoarrow import GribReader, _sources

HERE = Path(__file__).parent
MULTI = HERE / "multi_version_multi_grids.grib"  # 12 messages, GRIB1 and GRIB2, several grids
LAMBERT = HERE / "lambert_small.grib2"
MASKED = HERE / "windows_masked.grib2"
STEPS = [HERE / f"windows_gfs_f{step}.grib2" for step in ("003", "006", "009", "012")]  # accumulations in buckets
LOCATIONS = pa.table({"lat": [59.9, 58.2, 58.9], "lon": [10.7, 8.0, 5.7], "name": ["a", "b", "c"]})
REGION = {"type": "Polygon", "coordinates": [[[4, 58], [12, 58], [12, 62], [4, 62], [4, 58]]]}


@pytest.fixture
def joined(tmp_path):
    """One file with the messages of several."""

    def join(files):
        (tmp_path / "joined").mkdir(exist_ok=True)
        path = tmp_path / "joined" / "all.grib2"
        path.write_bytes(b"".join(Path(f).read_bytes() for f in files))
        return path

    return join


def same(got, expected):
    """The same rows; dictionaries may hold their entries in another order."""
    got, expected = (
        pl.from_arrow(t.cast(pa.schema([pa.field(f.name, getattr(f.type, "value_type", f.type)) for f in t.schema])))
        for t in (got, expected)
    )
    assert got.schema == expected.schema
    assert got.equals(expected, null_equal=True)


CONFIGURATIONS = {
    "grid": lambda r: r,
    "where": lambda r: r.where(variable=["10u", "2t"]),
    "locations": lambda r: r.with_locations(LOCATIONS),
    "neighbours": lambda r: r.with_locations(LOCATIONS, neighbours=3),
    "shapes": lambda r: r.with_shapes(REGION),
}


@pytest.mark.parametrize("configuration", CONFIGURATIONS)
@pytest.mark.parametrize("workers", [1, 4])
def test_to_table(configuration, workers, joined):
    configure, files = CONFIGURATIONS[configuration], [MULTI, LAMBERT, MULTI, MASKED]
    options = {"identity_columns": True, "max_workers": workers}
    expected = configure(GribReader(joined(files))).to_table(**options)
    assert expected.num_rows > 0
    reader = configure(GribReader(files))
    same(reader.to_table(**options), expected)
    same(reader.to_table(**options), expected)  # a second pass


def test_messages_and_map(joined):
    files = [MULTI, LAMBERT]
    reader, one = GribReader(files), GribReader(joined(files))
    described = lambda m: (m.get_grib_message_id(), m.variable, m.level, m.step, m.get_data().num_rows)  # noqa: E731
    expected = [described(m) for m in one]
    assert [described(m) for m in reader] == expected and [e[0] for e in expected] == list(range(15))
    assert list(reader.map(described, max_workers=4)) == expected
    kept = list(reader)  # usable after their files are closed
    assert [described(m) for m in kept] == expected
    iteration = iter(reader)
    next(iteration)
    assert len(list(reader)) == 15
    with pytest.raises(RuntimeError, match="abandoned"):
        next(iteration)


@pytest.mark.parametrize("options", [{}, {"single_file": True}, {"layout": "normalized"}, {"partition_by": ["shortName"]}])
def test_to_parquet_and_back(options, tmp_path, joined):
    files = [MULTI, LAMBERT, MULTI]
    for name, source in (("several", files), ("one", joined(files))):
        GribReader(source).to_parquet(tmp_path / name, max_workers=4, **options)
    got, expected = (gta.open(tmp_path / name, format="table") for name in ("several", "one"))
    assert sorted(f.field_id for f in got) == sorted(f.field_id for f in expected) == list(range(27))
    order = [("message_id", "ascending"), ("Latitudes", "ascending"), ("Longitudes", "ascending")]
    same(got.to_table().sort_by(order), expected.to_table().sort_by(order))


def test_a_pattern(tmp_path):
    for number in (2, 0, 1):
        shutil.copy(LAMBERT, tmp_path / f"gfs.f{number}")
        (tmp_path / f"gfs.f{number}.idx").write_text("1:0:d=2024010100:TMP:surface:anl:\n")
    pattern = str(tmp_path / "gfs.f*")
    for reader in (GribReader(pattern), GribReader(Path(pattern)), gta.open(pattern)):
        assert isinstance(reader, GribReader)
        assert [Path(p).name for p in reader._file_paths()] == ["gfs.f0", "gfs.f1", "gfs.f2"]
        assert len(list(reader)) == 9
        assert "3 files" in repr(reader)
    with pytest.raises(FileNotFoundError, match="no files match"):
        gta.open(str(tmp_path / "hrrr*"))


def test_summary(joined):
    files = [MULTI, LAMBERT]
    reader, one = gta.open(files), GribReader(joined(files))
    iteration = iter(reader)
    next(iteration)
    got, expected = str(reader.summary()).splitlines()[1:], str(one.summary()).splitlines()[1:]
    assert got == expected
    assert next(iteration).get_grib_message_id() == 1  # not disturbed


def test_memory_and_files_mix(joined):
    reader = GribReader([MULTI.read_bytes(), LAMBERT, memoryview(MULTI.read_bytes())])
    same(reader.to_table(), GribReader(joined([MULTI, LAMBERT, MULTI])).to_table())


# derived fields ------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("original", ["retain", "drop"])
@pytest.mark.parametrize("files", [STEPS, STEPS[::-1], STEPS[1:]], ids=["steps", "reversed", "a part"])
def test_with_derived(original, files, joined):
    """The windows need the fields of other files of the list. With a part of them, the files next to them are not
    looked at, as for one file without others around it."""
    derivation = gta.deaccumulated("tp", on_gap="null")
    expected = GribReader(joined(files)).with_derived(derivation, original=original).to_table()
    reader = GribReader(files).with_derived(derivation, original=original)
    got = reader.to_table()
    same(got, expected)
    assert expected.filter(expected["derived"]).num_rows > 0
    same(reader.to_table(max_workers=4), expected)


def test_derived_fields_look_elsewhere_if_asked():
    derivation = gta.deaccumulated("tp")
    alone = GribReader([STEPS[3]]).with_derived(derivation, original="drop", search=STEPS[:3]).to_table()
    same(alone, GribReader(STEPS[3]).with_derived(derivation, original="drop", search=STEPS[:3]).to_table())
    beside = GribReader([STEPS[3]]).with_derived(derivation, original="drop", search="directory").to_table()
    same(beside, GribReader(STEPS[3]).with_derived(derivation, original="drop").to_table())


def test_functions_of_a_reader(joined):
    one = joined(STEPS)
    same(gta.deaccumulate(GribReader(STEPS), "tp"), gta.deaccumulate(GribReader(one), "tp"))
    wind = [HERE / "windows_temperature_gfs.grib2", *STEPS]
    same(gta.time_mean(GribReader(wind), "2t", interval=24, on_gap="null"), gta.time_mean(GribReader(joined(wind)), "2t", interval=24, on_gap="null"))


# files ---------------------------------------------------------------------------------------------------------------


def _open_files():
    return len(os.listdir("/dev/fd"))


@pytest.mark.skipif(not os.path.isdir("/dev/fd"), reason="no /dev/fd")
def test_files_are_closed():
    reader = GribReader([LAMBERT] * 50)
    before = _open_files()
    kept = list(reader)
    assert len(kept) == 150 and _open_files() <= before
    iteration = iter(reader)
    next(iteration)
    assert _open_files() <= before + 1
    derived = GribReader(STEPS).with_derived(gta.deaccumulated("tp"))
    derived.to_table()
    assert len(derived._files._open) <= _sources._MAX_OPEN


def test_few_files_are_open_for_derived_fields(monkeypatch, joined):
    monkeypatch.setattr(_sources, "_MAX_OPEN", 1)
    derivation = gta.deaccumulated("tp", on_gap="null")
    reader = GribReader(STEPS).with_derived(derivation)
    same(reader.to_table(max_workers=4), GribReader(joined(STEPS)).with_derived(derivation).to_table())
    assert len(reader._files._open) == 1


def test_configured_again_after_a_pass():
    reader = GribReader([MULTI, MULTI]).with_locations(LOCATIONS)
    reader.to_table()
    fewer = LOCATIONS.slice(1, 1)
    same(reader.with_locations(fewer).to_table(), GribReader([MULTI, MULTI]).with_locations(fewer).to_table())
    assert reader._core.locationCacheSize() > 0  # shared by the files


def test_a_closed_core_says_so():
    core = gta._core.GribReader(str(LAMBERT))
    message = core.messageAt(0, 0)
    core.closeFile()
    core.closeFile()
    assert message.getShortName() == "refc"
    for read in (lambda: core.messageAt(0, 0), core.startIteration):
        with pytest.raises(gta.GribException, match="closed"):
            read()


# URLs ----------------------------------------------------------------------------------------------------------------


def test_urls(joined):
    files = {}
    for path in STEPS:
        files[f"/{path.name}"], files[f"/{path.name}.idx"] = path.read_bytes(), make_idx(path).encode()
    with RangeServer(files) as server:
        urls = [f"{server.base}/{path.name}" for path in STEPS]
        reader = gta.open(urls)
        same(reader.to_table(), GribReader(joined(STEPS)).to_table())
        # a file without a match is left out
        last = gta.open(urls, where=r"12 hour").to_table()
        assert set(last["step"].to_pylist()) == {12}
        with pytest.raises(ValueError, match="No index row matches"):
            gta.open(urls, where=":NOPE:")
        derivation = gta.deaccumulated("tp", on_gap="null")
        wanted = GribReader(joined(STEPS)).with_derived(derivation, original="drop").to_table()
        got = gta.open(urls, where=":TP:").with_derived(derivation, original="drop").to_table()
        pick = lambda t: t.filter(t["derived"]).sort_by([("step", "ascending"), ("Latitudes", "ascending"), ("Longitudes", "ascending")])  # noqa: E731
        same(pick(got), pick(wanted))
        with pytest.raises(ValueError, match="index= is for one URL"):
            GribReader.from_url(urls, index=urls[0] + ".idx")
        with pytest.raises(FileNotFoundError):
            gta.open([urls[0], server.base + "/missing.grib2"])


def test_errors(tmp_path):
    with pytest.raises(ValueError, match="no files"):
        GribReader([])
    with pytest.raises(gta.NoSuchGribFileException):
        GribReader([LAMBERT, "missing.grib"])
    with pytest.raises(TypeError, match="not int"):
        GribReader([LAMBERT, 12])
    with pytest.raises(ValueError, match="from_url"):
        GribReader(["https://example.com/a.grib2"])
    with pytest.raises(ValueError, match="together"):
        gta.open([LAMBERT, "https://example.com/a.grib2"])
    with pytest.raises(ValueError, match="only be GRIB"):
        gta.open(["https://example.com/a.zarr", "https://example.com/b.zarr"])
    with pytest.raises(ValueError, match="only be GRIB"):
        gta.open([LAMBERT], format="zarr")
    with pytest.raises(TypeError, match="no keyword"):
        gta.open([LAMBERT], where=":TMP:")
    empty = tmp_path / "text.txt"
    empty.write_text("not GRIB")
    with pytest.raises(ValueError, match="not a GRIB file"):
        gta.open([LAMBERT, empty])
    with pytest.raises(gta.GribException, match="text.txt"):
        list(GribReader([LAMBERT, empty]))
    with pytest.raises(ValueError, match="several files can not be scanned"):
        gta.grib_dataset(GribReader([LAMBERT]))
