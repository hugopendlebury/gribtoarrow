"""User settable defaults and overrides (issue #53): precedence of the call argument, the reader, a ``settings`` block,
``set_defaults``, the environment and the library default, for ``longitudes``, ``names``, ``max_workers`` and
``prefetch``."""

import asyncio
import os
import subprocess
import sys
import threading
from pathlib import Path

import pyarrow as pa
import pytest

import gribtoarrow
from gribtoarrow import GribReader, _settings

HERE = Path(__file__).resolve().parent
NORWAY = str(HERE / "norway.grb")
LOCATIONS = pa.table({"surrogate_key": [1, 2], "lat": [58.0, 58.3], "lon": [7.5, 8.2]})
SIX_HOURS = HERE / "ecmwfaifs6h.grib"
GEFS = str(HERE / "gep01.t00z.pgrb2a.0p50.f003")
ECMWF_TP = str(HERE / "windows_ecmwf_tp.grib2")
BOX = {"a": {"type": "Polygon", "coordinates": [[[7.2, 58.0], [8.4, 58.0], [8.4, 58.5], [7.2, 58.5], [7.2, 58.0]]]}}
V1 = ["latitude", "longitude", "value"]
LEGACY = ["Latitudes", "Longitudes", "Values"]


@pytest.fixture(autouse=True)
def clean_settings():
    _settings.reset_defaults()
    yield
    _settings.reset_defaults()


def reader(**kwargs):
    return GribReader(NORWAY, **kwargs)


def first_columns(source, **kwargs):
    return next(iter(source)).get_data(**kwargs).column_names


def source_of(name):
    return gribtoarrow.get_defaults()[name].source


# ---------------------------------------------------------------------------------------------------------------------
# precedence


def test_library_defaults():
    defaults = gribtoarrow.get_defaults()
    assert {k: (v.value, v.source) for k, v in defaults.items()} == {
        "longitudes": ("normalised", "default"),
        "names": ("legacy", "default"),
        "missing": ("null", "default"),
        "variable_names": ("off", "default"),
        "max_workers": (None, "default"),
        "prefetch": (None, "default"),
    }


def test_process_default_beats_library_default():
    gribtoarrow.set_defaults(names="v1", max_workers=3)
    assert gribtoarrow.get_defaults()["names"] == gribtoarrow.Setting("v1", "set_defaults")
    assert source_of("max_workers") == "set_defaults"
    assert first_columns(reader()) == V1


def test_settings_block_beats_set_defaults_and_restores():
    gribtoarrow.set_defaults(names="v1")
    with gribtoarrow.settings(names="legacy", longitudes="file"):
        assert gribtoarrow.get_defaults()["names"] == gribtoarrow.Setting("legacy", "settings")
        assert first_columns(reader()) == LEGACY
        with gribtoarrow.settings(names="v1"):  # nested: longitudes of the outer block is kept
            assert gribtoarrow.get_defaults()["longitudes"].value == "file"
            assert gribtoarrow.get_defaults()["names"].value == "v1"
        assert gribtoarrow.get_defaults()["names"].value == "legacy"
    assert gribtoarrow.get_defaults()["names"] == gribtoarrow.Setting("v1", "set_defaults")
    assert gribtoarrow.get_defaults()["longitudes"].source == "default"


def test_reader_beats_settings_block():
    with gribtoarrow.settings(names="legacy"):
        assert first_columns(reader(names="v1")) == V1
        assert first_columns(reader()) == LEGACY


def test_call_beats_reader():
    message = next(iter(reader(names="v1", longitudes="file")))
    assert message.get_data(names="legacy").column_names == LEGACY
    assert message.get_data().column_names == V1
    assert message.get_data(longitudes="both").column_names == ["latitude", "longitude", "file_longitude", "value"]
    file_lon = message.get_data().column("longitude")
    assert message.get_data(longitudes="file").column("longitude").equals(file_lon)
    normalised = message.get_data(longitudes="normalised").column("longitude")
    assert not normalised.equals(file_lon) or max(file_lon.to_pylist()) < 180


def test_longitudes_each_level():
    r_file = reader(longitudes="file")
    message_default = next(iter(reader()))
    raw = next(iter(r_file)).get_data().column("Longitudes")
    assert message_default.get_data(longitudes="file").column("Longitudes").equals(raw)
    gribtoarrow.set_defaults(longitudes="file")
    assert next(iter(reader())).get_data().column("Longitudes").equals(raw)
    with gribtoarrow.settings(longitudes="both"):
        assert "FileLongitudes" in first_columns(reader())
        assert "FileLongitudes" not in first_columns(reader(longitudes="normalised"))


def test_validation():
    with pytest.raises(ValueError, match="longitudes"):
        gribtoarrow.set_defaults(longitudes="west")
    with pytest.raises(ValueError, match="names"):
        gribtoarrow.settings(names="v2").__enter__()
    with pytest.raises(ValueError, match="at least 1"):
        gribtoarrow.set_defaults(max_workers=0)
    with pytest.raises(ValueError, match="integer"):
        gribtoarrow.set_defaults(prefetch=1.5)
    with pytest.raises(ValueError):
        reader(longitudes="west")
    with pytest.raises(TypeError):
        gribtoarrow.set_defaults(colour="red")


# ---------------------------------------------------------------------------------------------------------------------
# the old API


def test_old_api_is_a_wrapper_of_the_new_one():
    gribtoarrow.set_longitudes("file")
    gribtoarrow.set_column_names("v1")
    assert gribtoarrow.get_longitudes() == "file"
    assert gribtoarrow.get_column_names() == "v1"
    assert source_of("longitudes") == source_of("names") == "set_defaults"
    with gribtoarrow.longitudes("both"), gribtoarrow.column_names("legacy"):
        assert gribtoarrow.get_longitudes() == "both"
        assert gribtoarrow.get_column_names() == "legacy"
        assert source_of("names") == "settings"
    assert gribtoarrow.get_longitudes() == "file"
    assert gribtoarrow.get_column_names() == "v1"


# ---------------------------------------------------------------------------------------------------------------------
# a reader's setting reaches everything it makes


@pytest.mark.parametrize(
    "make",
    [
        lambda r: r.with_locations(LOCATIONS, max_distance=0.5),
        lambda r: r.where(variable="2t"),
        lambda r: r.with_locations(LOCATIONS, max_distance=0.5).where(variable="2t"),
    ],
)
def test_reader_setting_survives_configuration(make):
    table = make(reader(names="v1", longitudes="file")).to_table()
    assert {"latitude", "longitude", "value"} <= set(table.column_names)
    assert not {"Longitudes", "nearestlongitude", "FileLongitudes"} & set(table.column_names)


def test_reader_setting_applies_to_to_table_and_parquet(tmp_path):
    r = reader(names="v1", longitudes="both")
    table = r.to_table()
    assert "file_longitude" in table.column_names and "Values" not in table.column_names
    r.to_parquet(tmp_path / "out")
    import pyarrow.dataset as ds

    assert "file_longitude" in ds.dataset(tmp_path / "out").schema.names


def test_reader_setting_applies_to_locations_and_shapes():
    r = reader(names="v1").with_locations(LOCATIONS, max_distance=0.5)
    assert {"latitude", "longitude"} <= set(next(iter(r)).get_data_with_locations().column_names)
    assert "nearestlatitude" not in r.to_table().column_names


def test_reader_setting_arrow_stream():
    message = next(iter(reader(names="v1")))
    assert pa.table(message).column_names == V1


def test_open_passes_the_settings():
    assert first_columns(gribtoarrow.open(NORWAY, names="v1")) == V1
    data = Path(NORWAY).read_bytes()
    assert first_columns(gribtoarrow.open(data, names="v1")) == V1
    assert first_columns(GribReader.from_bytes(data, names="v1")) == V1


def test_sibling_readers_keep_the_setting():
    r = reader(names="v1")
    other = GribReader(NORWAY)
    r._replay_into(other)
    assert other._own_settings == {"names": "v1"}


# ---------------------------------------------------------------------------------------------------------------------
# threads


def test_settings_block_is_per_thread():
    seen = {}
    inside = threading.Event()
    done = threading.Event()

    def block():
        with gribtoarrow.settings(names="v1"):
            inside.set()
            done.wait(5)

    thread = threading.Thread(target=block)
    thread.start()
    inside.wait(5)
    try:
        seen["main"] = gribtoarrow.get_defaults()["names"].value
    finally:
        done.set()
        thread.join()
    assert seen["main"] == "legacy"


def test_map_workers_see_the_settings_block():
    r = reader()
    with gribtoarrow.settings(names="v1", longitudes="both"):
        columns = list(r.map(lambda m: m.get_data().column_names, max_workers=3))
    assert columns and all(c == ["latitude", "longitude", "file_longitude", "value"] for c in columns)
    assert list(r.map(lambda m: m.get_data().column_names))[0] == LEGACY


def test_map_and_to_table_use_max_workers_and_prefetch_settings():
    names = set()
    r = reader()
    with gribtoarrow.settings(max_workers=2, prefetch=1):
        list(r.map(lambda m: names.add(threading.current_thread().name)))
    assert len(names) <= 2
    with pytest.raises(ValueError, match="max_workers"):
        r.map(lambda m: m, max_workers=0)
    gribtoarrow.set_defaults(max_workers=1)
    names.clear()
    list(r.map(lambda m: names.add(threading.current_thread().name)))
    assert len(names) == 1
    assert r.to_table().num_rows > 0


# ---------------------------------------------------------------------------------------------------------------------
# the environment
#: the variables of the settings; others (e.g. GRIBTOARROW_DLL_DIRS, which Windows needs to load _core) are kept
_SETTING_VARIABLES = frozenset(("GRIBTOARROW_LONGITUDES", "GRIBTOARROW_NAMES", "GRIBTOARROW_MAX_WORKERS", "GRIBTOARROW_PREFETCH"))


def run_python(code, **env):
    full = {k: v for k, v in os.environ.items() if k not in _SETTING_VARIABLES}
    full.update(env)
    return subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=full, cwd=HERE.parent / "tests")


SHOW = "import gribtoarrow as g; print({k: (v.value, v.source) for k, v in g.get_defaults().items()})"


def test_environment_variables():
    result = run_python(
        SHOW,
        GRIBTOARROW_LONGITUDES="file",
        GRIBTOARROW_NAMES="v1",
        GRIBTOARROW_MAX_WORKERS="4",
        GRIBTOARROW_PREFETCH="7",
    )
    assert result.returncode == 0, result.stderr
    assert eval(result.stdout) == {
        "longitudes": ("file", "env"),
        "names": ("v1", "env"),
        "missing": ("null", "default"),
        "variable_names": ("off", "default"),
        "max_workers": (4, "env"),
        "prefetch": (7, "env"),
    }


def test_empty_environment_variable_is_unset():
    result = run_python(SHOW, GRIBTOARROW_NAMES="", GRIBTOARROW_MAX_WORKERS="")
    assert result.returncode == 0, result.stderr
    assert eval(result.stdout)["names"] == ("legacy", "default")


def test_environment_is_below_set_defaults():
    code = "import gribtoarrow as g; g.set_defaults(names='legacy'); print(g.get_defaults()['names'].source, g.get_column_names())"
    result = run_python(code, GRIBTOARROW_NAMES="v1")
    assert result.stdout.split() == ["set_defaults", "legacy"]


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("GRIBTOARROW_LONGITUDES", "west"),
        ("GRIBTOARROW_NAMES", "v2"),
        ("GRIBTOARROW_MAX_WORKERS", "0"),
        ("GRIBTOARROW_MAX_WORKERS", "many"),
        ("GRIBTOARROW_PREFETCH", "-1"),
    ],
)
def test_invalid_environment_raises_at_import_naming_the_variable(variable, value):
    result = run_python("import gribtoarrow", **{variable: value})
    assert result.returncode != 0
    assert variable in result.stderr
    assert "ValueError" in result.stderr


def test_environment_changes_cli_output():
    command = [sys.executable, "-m", "gribtoarrow", "convert", str(SIX_HOURS), "--where", "variable=2t"]
    base = {k: v for k, v in os.environ.items() if k not in _SETTING_VARIABLES}
    legacy = subprocess.run(command, capture_output=True, text=True, env=base, check=True)
    v1 = subprocess.run(command, capture_output=True, text=True, env={**base, "GRIBTOARROW_NAMES": "v1"}, check=True)
    assert "Latitudes" in legacy.stdout.splitlines()[0]
    assert "latitude" in v1.stdout.splitlines()[0] and "Latitudes" not in v1.stdout.splitlines()[0]


@pytest.mark.skipif(not hasattr(gribtoarrow._core, "ZarrArray"), reason="built without Zarr support")
def test_zarr_reader_setting():
    store = str(HERE / "data" / "zarr" / "stores" / "era5_like_v2.zarr")
    r = gribtoarrow.ZarrReader(store, names="v1", longitudes="both")
    assert next(iter(r)).get_data().column_names == ["latitude", "longitude", "file_longitude", "value"]
    assert r.to_table().column_names[-4:] == ["latitude", "longitude", "file_longitude", "value"]
    clone = r.where()  # copies keep it
    assert "file_longitude" in clone.to_table().column_names
    assert "Latitudes" in next(iter(gribtoarrow.open(store))).get_data().column_names
    assert "latitude" in next(iter(gribtoarrow.open(store, names="v1"))).get_data().column_names


# ---------------------------------------------------------------------------------------------------------------------
# the reader's setting reaches the derived streams and get_data_in_shapes


def _wind(**kwargs):
    return gribtoarrow.wind(GribReader(NORWAY, **kwargs).where(variable=["10u", "10v"], step=0))


def _precip(**kwargs):
    return gribtoarrow.precip_type(GribReader(GEFS, **kwargs))


def _dewpoint(**kwargs):
    return gribtoarrow.dewpoint(GribReader(GEFS, **kwargs).where(variable=["2t", "2r"]))


def _windows(**kwargs):
    return GribReader(ECMWF_TP, **kwargs).with_derived(gribtoarrow.deaccumulated("tp"), original="drop").to_table()


DERIVED = [_wind, _precip, _dewpoint, _windows]
DERIVED_IDS = ["wind", "precip_type", "dewpoint", "windows"]


@pytest.mark.parametrize("stream", DERIVED, ids=DERIVED_IDS)
def test_reader_names_v1_reach_derived_streams(stream):
    columns = stream(names="v1").column_names
    assert {"latitude", "longitude"} <= set(columns)
    assert not {"Latitudes", "Longitudes", "Values"} & set(columns)
    assert "Latitudes" in stream().column_names


@pytest.mark.parametrize("stream", DERIVED, ids=DERIVED_IDS)
def test_reader_longitudes_both_reach_derived_streams(stream):
    columns = stream(names="v1", longitudes="both").column_names
    assert "file_longitude" in columns
    assert "FileLongitudes" not in columns
    assert "file_longitude" not in stream(names="v1").column_names


@pytest.mark.parametrize("stream", DERIVED, ids=DERIVED_IDS)
def test_call_argument_beats_reader_for_derived_streams(stream):
    # the reader says v1, the setting of the settings block is ignored by the reader too
    with gribtoarrow.settings(names="v1"):
        assert "Latitudes" in stream(names="legacy").column_names


def test_settings_block_reaches_derived_streams_built_inside_it():
    with gribtoarrow.settings(names="v1", longitudes="both"):
        assert {"latitude", "longitude", "file_longitude"} <= set(_wind().column_names)
        assert {"latitude", "longitude", "file_longitude"} <= set(_precip().column_names)
    assert "Latitudes" in _wind().column_names


def test_reader_setting_reaches_get_data_in_shapes():
    # the shapes table always has the v1 names (documented), so the names setting cannot change it;
    # the longitudes setting of the reader does reach it
    r = GribReader(NORWAY, names="v1", longitudes="both").with_shapes(BOX, if_empty="skip")
    table = next(iter(r)).get_data_in_shapes()
    assert {"latitude", "longitude", "file_longitude", "value"} <= set(table.column_names)
    assert not {"Latitudes", "Values", "FileLongitudes"} & set(table.column_names)
    legacy = next(iter(r)).get_data_in_shapes(names="legacy")
    assert legacy.equals(table)
    plain = next(iter(GribReader(NORWAY, names="legacy").with_shapes(BOX, if_empty="skip")))
    assert "file_longitude" not in plain.get_data_in_shapes().column_names


def test_settings_block_reaches_get_data_in_shapes():
    message = next(iter(GribReader(NORWAY).with_shapes(BOX, if_empty="skip")))
    assert "file_longitude" not in message.get_data_in_shapes().column_names
    with gribtoarrow.settings(longitudes="both"):
        assert "file_longitude" in message.get_data_in_shapes().column_names
    assert "file_longitude" not in message.get_data_in_shapes().column_names


# ---------------------------------------------------------------------------------------------------------------------
# asyncio tasks, nested blocks and exceptions


def test_settings_block_in_a_task_does_not_leak_into_a_concurrent_task():
    async def scenario():
        inside = asyncio.Event()
        release = asyncio.Event()
        seen = {}

        async def holder():
            with gribtoarrow.settings(names="v1", longitudes="file"):
                inside.set()
                await release.wait()
                seen["holder"] = gribtoarrow.get_defaults()["names"].value

        async def bystander():
            await inside.wait()  # the holder's block is open right now
            seen["bystander"] = gribtoarrow.get_defaults()["names"]
            seen["bystander_longitudes"] = gribtoarrow.get_defaults()["longitudes"]
            release.set()

        await asyncio.gather(holder(), bystander())
        return seen

    seen = asyncio.run(scenario())
    assert seen["holder"] == "v1"
    assert seen["bystander"] == gribtoarrow.Setting("legacy", "default")
    assert seen["bystander_longitudes"] == gribtoarrow.Setting("normalised", "default")


def test_settings_block_in_a_task_is_seen_by_its_own_readers_only():
    async def scenario():
        async def in_block():
            with gribtoarrow.settings(names="v1"):
                await asyncio.sleep(0)
                return _wind().column_names

        async def outside():
            await asyncio.sleep(0)
            return _wind().column_names

        return await asyncio.gather(in_block(), outside())

    inside, outside = asyncio.run(scenario())
    assert "latitude" in inside and "Latitudes" not in inside
    assert "Latitudes" in outside


def test_nested_blocks_restore_after_an_exception():
    gribtoarrow.set_defaults(names="v1")
    with gribtoarrow.settings(longitudes="file"):
        with pytest.raises(RuntimeError):
            with gribtoarrow.settings(names="legacy", longitudes="both"):
                assert gribtoarrow.get_defaults()["names"].value == "legacy"
                raise RuntimeError("boom")
        defaults = gribtoarrow.get_defaults()
        assert defaults["names"] == gribtoarrow.Setting("v1", "set_defaults")
        assert defaults["longitudes"] == gribtoarrow.Setting("file", "settings")
    assert gribtoarrow.get_defaults()["longitudes"] == gribtoarrow.Setting("normalised", "default")
    assert first_columns(reader()) == V1


def test_block_exception_inside_a_task_restores_the_task_only():
    async def scenario():
        async def failing():
            with pytest.raises(KeyError):
                with gribtoarrow.settings(names="v1"):
                    raise KeyError("boom")
            return gribtoarrow.get_defaults()["names"].value

        return await asyncio.create_task(failing())

    assert asyncio.run(scenario()) == "legacy"
    assert gribtoarrow.get_defaults()["names"].value == "legacy"


# ---------------------------------------------------------------------------------------------------------------------
# where a value is reported as coming from


def test_source_when_one_setting_is_set_at_several_layers():
    gribtoarrow.set_defaults(names="v1")
    assert source_of("names") == "set_defaults"
    with gribtoarrow.settings(names="legacy"):
        assert source_of("names") == "settings"
        with gribtoarrow.settings(names="v1"):
            assert gribtoarrow.get_defaults()["names"] == gribtoarrow.Setting("v1", "settings")
        assert gribtoarrow.get_defaults()["names"] == gribtoarrow.Setting("legacy", "settings")
    assert source_of("names") == "set_defaults"


def test_reset_defaults_of_one_setting():
    gribtoarrow.set_defaults(names="v1")
    _settings.reset_defaults("names")
    assert gribtoarrow.get_defaults()["names"] == gribtoarrow.Setting("legacy", "default")


def test_a_reader_setting_is_not_reported_by_get_defaults():
    reader(names="v1", longitudes="file")
    assert gribtoarrow.get_defaults()["names"] == gribtoarrow.Setting("legacy", "default")
    assert gribtoarrow.get_defaults()["longitudes"] == gribtoarrow.Setting("normalised", "default")


def test_source_of_env_under_settings_block_and_set_defaults():
    code = (
        "import gribtoarrow as g\n"
        "a = g.get_defaults()['prefetch']\n"
        "with g.settings(prefetch=3):\n"
        "    b = g.get_defaults()['prefetch']\n"
        "g.set_defaults(prefetch=5)\n"
        "c = g.get_defaults()['prefetch']\n"
        "with g.settings(prefetch=9):\n"
        "    d = g.get_defaults()['prefetch']\n"
        "print([(x.value, x.source) for x in (a, b, c, d)])\n"
    )
    result = run_python(code, GRIBTOARROW_PREFETCH="7")
    assert result.returncode == 0, result.stderr
    assert eval(result.stdout) == [(7, "env"), (3, "settings"), (5, "set_defaults"), (9, "settings")]
