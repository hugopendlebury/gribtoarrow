"""User settable defaults and overrides (issue #53): precedence of the call argument, the reader, a ``settings`` block,
``set_defaults``, the environment and the library default, for ``longitudes``, ``names``, ``max_workers`` and
``prefetch``."""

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


def run_python(code, **env):
    full = {k: v for k, v in os.environ.items() if not k.startswith("GRIBTOARROW_")}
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
    base = {k: v for k, v in os.environ.items() if not k.startswith("GRIBTOARROW_")}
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
