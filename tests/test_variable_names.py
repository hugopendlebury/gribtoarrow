"""``variable_names=``: the ``variable`` and ``units`` columns of to_table / to_parquet (#73)."""

import json
import warnings
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

import gribtoarrow as gta
from gribtoarrow import GribReader, TableReader, ZarrReader, _settings

HERE = Path(__file__).parent
ECMWF = str(HERE / "windows_ecmwf_tp.grib2")
GFS = str(HERE / "windows_gfs_f003.grib2")
HRRR = str(HERE / "windows_hrrr.grib2")
GEFS = str(HERE / "gep01.t00z.pgrb2a.0p50.f003")
NEW = ["variable", "units"]


@pytest.fixture(autouse=True)
def clean_settings():
    _settings.reset_defaults()
    yield
    _settings.reset_defaults()


@pytest.fixture(autouse=True)
def no_warning():
    """Only the tests which expect the warning may give it."""
    with warnings.catch_warnings():
        warnings.filterwarnings("error", message="variable_names=")
        yield


def rows(table, *columns):
    plain = pa.table({c: table[c].cast(pa.string()) for c in columns})  # (group_by can't unify dictionaries)
    return {tuple(r.values()) for r in plain.group_by(list(columns)).aggregate([]).to_pylist()}


def points(reader):
    """Three locations on the grid of the first field."""
    grid = next(iter(reader)).get_data(longitudes="normalised")
    at = pa.array([grid.num_rows // 4, grid.num_rows // 2, grid.num_rows // 2 + 5])
    return pa.table({"surrogate_key": [1, 2, 3], "lat": grid["Latitudes"].take(at), "lon": grid["Longitudes"].take(at)})


def make_zarr(path, variable, attrs):
    """A 2 x 2 uncompressed Zarr v2 store with one field."""
    import struct

    def array(name, shape, values, dims, extra):
        (path / name).mkdir(parents=True)
        meta = {"zarr_format": 2, "shape": shape, "chunks": shape, "dtype": "<f8", "compressor": None,
                "fill_value": None, "order": "C", "filters": None}  # fmt: skip
        (path / name / ".zarray").write_text(json.dumps(meta))
        (path / name / ".zattrs").write_text(json.dumps({"_ARRAY_DIMENSIONS": dims, **extra}))
        (path / name / ".".join("0" * len(shape))).write_bytes(struct.pack(f"<{len(values)}d", *values))

    path.mkdir()
    (path / ".zgroup").write_text('{"zarr_format": 2}')
    array("latitude", [2], [51.0, 50.0], ["latitude"], {"units": "degrees_north"})
    array("longitude", [2], [0.0, 1.0], ["longitude"], {"units": "degrees_east"})
    array(variable, [2, 2], [280.0, 281.0, 282.0, 283.0], ["latitude", "longitude"], attrs)
    return str(path)


# ---------------------------------------------------------------------------------------------------------------------
# the columns


def test_off_by_default_and_nothing_else_changes():
    plain = GribReader(GFS).to_table()
    assert not set(NEW) & set(plain.column_names)
    named = GribReader(GFS).to_table(variable_names="canonical")
    at = named.column_names.index("shortName")
    assert named.column_names[at + 1 : at + 3] == NEW
    assert named.drop_columns(NEW).equals(plain)


def test_one_name_for_ecmwf_and_ncep_with_their_units():
    for convention, expected in (("canonical", "total_precipitation"), ("noaa", "APCP"), ("eccodes", "tp")):
        ecmwf = GribReader(ECMWF).where(variable="tp").to_table(variable_names=convention)
        ncep = GribReader(GFS).where(variable="tp").to_table(variable_names=convention)
        assert rows(ecmwf, "shortName", *NEW) == {("tp", expected, "m")}
        assert rows(ncep, "shortName", *NEW) == {("tp", expected, "kg m**-2")}


def test_a_mapping_by_param_id_then_short_name():
    names = {228: "rain", "tp": "other", "2t": "temperature"}
    assert rows(GribReader(ECMWF).where(variable="tp").to_table(variable_names=names), "variable") == {("rain",)}
    assert rows(GribReader(GFS).where(variable="tp").to_table(variable_names=names), "variable") == {("other",)}
    table = GribReader(GEFS).where(variable=["2t", "2r"]).to_table(variable_names=names)
    assert rows(table, "shortName", "variable") == {("2t", "temperature"), ("2r", "2r")}  # and no warning


def test_unnamed_variables_keep_their_short_name_with_one_warning(tmp_path):
    reader = GribReader(ECMWF).with_derived(gta.deaccumulated("tp", short_name="mine"), original="drop")
    names = rows(reader.to_table(variable_names="canonical"), "variable")
    assert ("mine",) in names  # the user's name: no warning
    reader = GribReader(GEFS).where(variable=["sithick", "2t"])
    with pytest.warns(UserWarning, match=r"no name for 1 variable.*sithick \(paramId \d+\)") as caught:
        table = reader.to_table(variable_names="canonical")
    assert len(caught) == 1
    assert rows(table, "shortName", "variable") == {("sithick", "sithick"), ("2t", "2m_temperature")}
    with pytest.warns(UserWarning, match="sithick"):
        reader.to_parquet(tmp_path / "out", variable_names="canonical")


@pytest.mark.parametrize("how", ["locations", "shapes", "h3"])
def test_points_shapes_and_hexagons(how):
    reader = GribReader(ECMWF).where(variable="tp")
    options = {}
    if how == "locations":
        reader.with_locations(points(reader))
    elif how == "shapes":
        where = points(reader)
        lat, lon = where["lat"][1].as_py(), where["lon"][1].as_py()
        ring = [[lon - 2, lat - 2], [lon + 2, lat - 2], [lon + 2, lat + 2], [lon - 2, lat + 2], [lon - 2, lat - 2]]
        reader.with_shapes({"a": {"type": "Polygon", "coordinates": [ring]}})
    else:
        options = {"h3_resolution": 1, "h3_method": "conservative"}
    table = reader.to_table(variable_names="canonical", **options)
    assert table.num_rows
    assert rows(table, *NEW) == {("total_precipitation", "m")}


def test_units_are_null_once_a_conversion_changed_the_values():
    reader = GribReader(GEFS).where(variable=["2t", "10u"])
    conversions = pa.table({"parameterId": [167], "addition_value": [None], "subtraction_value": [273.15],
                            "multiplication_value": [None], "division_value": [None], "ceiling_value": [None]},
                           schema=pa.schema([("parameterId", pa.int64()), *((f"{n}_value", pa.float64()) for n in (
                               "addition", "subtraction", "multiplication", "division", "ceiling"))]))  # fmt: skip
    reader.with_conversions(conversions).with_locations(points(reader))
    table = reader.to_table(variable_names="canonical")
    assert rows(table, *NEW) == {("2m_temperature", None), ("10m_u_component_of_wind", "m s**-1")}
    whole = reader.to_table(variable_names="canonical", with_locations=False)  # not converted
    assert ("2m_temperature", "K") in rows(whole, *NEW)


def test_empty_result_has_the_same_schema(tmp_path):
    full = GribReader(GFS).to_table(variable_names="canonical")
    empty = GribReader(GFS).where(variable="nothing")
    assert empty.to_table(variable_names="canonical").schema.equals(full.schema)
    empty.to_parquet(tmp_path / "e.parquet", single_file=True, variable_names="canonical")
    assert pq.read_schema(tmp_path / "e.parquet").names == full.column_names


def test_a_location_column_of_that_name_is_an_error():
    reader = GribReader(ECMWF)
    reader.with_locations(points(reader).append_column("units", pa.array(["a", "b", "c"])))
    assert "units" in reader.to_table().column_names
    with pytest.raises(ValueError, match="already has a column 'units'"):
        reader.to_table(variable_names="canonical")


# ---------------------------------------------------------------------------------------------------------------------
# the setting


def test_precedence_and_switching_it_off():
    def name(reader, **kwargs):
        table = reader.where(variable="tp").to_table(**kwargs)
        return table["variable"][0].as_py() if "variable" in table.column_names else None

    assert name(GribReader(ECMWF, variable_names="noaa")) == "APCP"
    gta.set_defaults(variable_names="canonical")
    assert name(GribReader(ECMWF)) == "total_precipitation"
    assert name(GribReader(ECMWF), variable_names="off") is None
    assert name(GribReader(ECMWF, variable_names="off")) is None
    with gta.settings(variable_names={"tp": "rain"}):
        assert name(GribReader(ECMWF)) == "rain"
        assert name(gta.open(ECMWF, variable_names="eccodes")) == "tp"
    assert name(GribReader.from_bytes(Path(ECMWF).read_bytes(), variable_names="noaa")) == "APCP"
    size = Path(ECMWF).stat().st_size
    assert name(GribReader.from_ranges(ECMWF, [(0, size)], variable_names="noaa")) == "APCP"


@pytest.mark.parametrize("bad", ["cf", "", 3, {1.5: "a"}, {True: "a"}, {"tp": ""}, {"tp": 3}])
def test_bad_values(bad):
    with pytest.raises(ValueError, match="variable_names"):
        GribReader(ECMWF).to_table(variable_names=bad)


def test_the_environment():
    assert _settings._load_env({"GRIBTOARROW_VARIABLE_NAMES": "noaa"}) == {"variable_names": "noaa"}
    with pytest.raises(ValueError, match="GRIBTOARROW_VARIABLE_NAMES"):
        _settings._load_env({"GRIBTOARROW_VARIABLE_NAMES": "cf"})


# ---------------------------------------------------------------------------------------------------------------------
# Parquet, and reading it back


@pytest.mark.parametrize("options", [{}, {"single_file": True}, {"layout": "normalized"}])
def test_parquet_round_trip(tmp_path, options):
    path = tmp_path / "out.parquet"
    GribReader(ECMWF).to_parquet(path, variable_names="canonical", **options)
    back = gta.open(path, format="table")
    assert {f.variable for f in back} == {m.variable for m in GribReader(ECMWF)}  # shortName, as before
    assert not set(NEW) & set(back.to_table().column_names)
    again = gta.open(path, format="table").where(variable="tp").to_table(variable_names="noaa")
    assert rows(again, "shortName", *NEW) == {("tp", "APCP", "m")}


def test_partition_by_the_name(tmp_path):
    for file, out in ((ECMWF, "a"), (GFS, "b")):
        GribReader(file).where(variable="tp").to_parquet(
            tmp_path / out, partition_by=["variable"], variable_names="canonical"
        )
        assert [p.name for p in (tmp_path / out).iterdir()] == ["variable=total_precipitation"]


def test_table_without_a_units_column_has_null_units():
    table = GribReader(ECMWF).where(variable="tp").to_table()
    named = TableReader(table).to_table(variable_names="canonical")
    assert rows(named, *NEW) == {("total_precipitation", None)}


# ---------------------------------------------------------------------------------------------------------------------
# what is computed from a field or a table


def test_derived_fields_have_their_own_name_and_units():
    reader = GribReader(ECMWF).with_derived(gta.deaccumulated("tp", rate=True), original="drop")
    table = reader.to_table(variable_names="canonical")
    assert ("avg_tprate", "mean_total_precipitation_rate", "kg m**-2 s**-1") in rows(table, "shortName", *NEW)
    assert "tp" not in {short for short, *_ in rows(table, "shortName", *NEW)}


def test_a_result_does_not_carry_the_columns_of_its_source(tmp_path):
    """A rate made from a table of amounts must not say it is in m."""
    plain = GribReader(ECMWF).where(variable="tp").to_table()
    named = GribReader(ECMWF).where(variable="tp").to_table(variable_names="canonical")
    expected = gta.deaccumulate(plain, "tp", rate=True)
    assert gta.deaccumulate(named, "tp", rate=True).equals(expected)
    pq.write_table(named, tmp_path / "t.parquet")
    from_file = gta.deaccumulate(tmp_path / "t.parquet", "tp", rate=True)
    assert not set(NEW) & set(from_file.column_names)

    uv = GribReader(GEFS).where(variable=["10u", "10v"])
    wind = gta.wind(uv.to_table(variable_names="canonical"))
    assert wind.equals(gta.wind(uv.to_table()))


def test_a_column_of_the_user_is_kept():
    reader = GribReader(ECMWF).where(variable="tp")
    reader.with_locations(points(reader).append_column("units", pa.array(["a", "b", "c"])))
    assert "units" in gta.deaccumulate(reader.to_table(), "tp").column_names


# ---------------------------------------------------------------------------------------------------------------------
# Zarr


@pytest.mark.parametrize(
    "variable, attrs, expected",
    [
        ("2m_temperature", {"units": "K"}, "2m_temperature"),
        ("t2m", {"units": "K"}, "2m_temperature"),
        ("anything", {"units": "K", "GRIB_paramId": 167}, "2m_temperature"),
    ],
)
def test_zarr(tmp_path, variable, attrs, expected):
    store = make_zarr(tmp_path / "s.zarr", variable, attrs)
    table = ZarrReader(store).to_table(variable_names="canonical")
    assert rows(table, "shortName", *NEW) == {(variable, expected, "K")}
    assert rows(ZarrReader(store).to_table(variable_names="eccodes"), "variable") == {("2t",)}
    where = pa.table({"lat": [50.0], "lon": [1.0]})
    located = ZarrReader(store).extract_points(where, variable_names="canonical")
    assert rows(located, *NEW) == {(expected, "K")}
    assert located.equals(ZarrReader(store).with_locations(where).to_table(variable_names="canonical"))
    shapes = {"a": {"type": "Polygon", "coordinates": [[[-1, 49], [2, 49], [2, 52], [-1, 52], [-1, 49]]]}}
    inside = ZarrReader(store, variable_names="canonical").extract_shapes(shapes)
    assert rows(inside, *NEW) == {(expected, "K")}


def test_an_unknown_zarr_variable_warns(tmp_path):
    store = make_zarr(tmp_path / "s.zarr", "t", {"units": "K"})
    with pytest.warns(UserWarning, match="no name for 1 variable.*: t$"):
        table = ZarrReader(store).to_table(variable_names="canonical")
    assert rows(table, *NEW) == {("t", "K")}


# ---------------------------------------------------------------------------------------------------------------------
# the command line


def test_cli(tmp_path):
    from gribtoarrow.cli import main

    out = tmp_path / "o.parquet"
    assert main(["convert", ECMWF, "--where", "variable=tp", "--variable-names", "canonical", "-o", str(out)]) == 0
    table = pq.read_table(out)
    assert pc.unique(table["variable"]).to_pylist() == ["total_precipitation"]
