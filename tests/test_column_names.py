"""Column names (issue #14): the ``"legacy"`` names (default) and the ``"v1"`` convention (``latitude``, ``longitude``,
``value``, always the grid point the value came from), set per call (``names=``) or for the process
(``gribtoarrow.set_column_names``). Runs without numpy."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import gribtoarrow
from gribtoarrow import GribReader, ZarrReader, _core, geometry, wind

HERE = Path(__file__).resolve().parent
NORWAY = str(HERE / "norway.grb")
STORE = str(HERE / "data" / "zarr" / "stores" / "era5_like_v2.zarr")
LOCATIONS = pa.table({"surrogate_key": [1, 2], "lat": [58.0, 58.3], "lon": [7.5, 8.2]})
BOX = {"type": "Polygon", "coordinates": [[[7.2, 58.0], [8.4, 58.0], [8.4, 58.5], [7.2, 58.5], [7.2, 58.0]]]}
ZARR_BOX = {"type": "Polygon", "coordinates": [[[10.0, 10.0], [30.0, 10.0], [30.0, 30.0], [10.0, 30.0], [10.0, 10.0]]]}
ZARR_LOCATIONS = pa.table({"lat": [10.0, 20.0], "lon": [30.0, 40.0]})

needs_zarr = pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")

LEGACY_GRID = ["Latitudes", "Longitudes", "Values"]
V1_GRID = ["latitude", "longitude", "value"]


@pytest.fixture(autouse=True)
def reset_names():
    gribtoarrow.set_column_names("legacy")
    yield
    gribtoarrow.set_column_names("legacy")


def message():
    return next(iter(GribReader(NORWAY)))


def located():
    return GribReader(NORWAY).with_locations(LOCATIONS, max_distance=0.5)


def message_with(locations):
    return next(iter(GribReader(NORWAY).with_locations(locations)))


def shaped():
    return GribReader(NORWAY).with_shapes({"a": BOX})


# ---- the setting ------------------------------------------------------------------------------------------------------


def test_default_is_legacy_and_setting_roundtrips():
    assert gribtoarrow.get_column_names() == "legacy"
    gribtoarrow.set_column_names("v1")
    assert gribtoarrow.get_column_names() == "v1"


def test_context_manager_restores():
    with gribtoarrow.column_names("v1"):
        assert gribtoarrow.get_column_names() == "v1"
    assert gribtoarrow.get_column_names() == "legacy"
    with pytest.raises(RuntimeError):
        with gribtoarrow.column_names("v1"):
            raise RuntimeError
    assert gribtoarrow.get_column_names() == "legacy"


def test_invalid_names_are_rejected():
    with pytest.raises(ValueError, match="names must be"):
        gribtoarrow.set_column_names("camel")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="names must be"):
        message().get_data(names="camel")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="names must be"):
        GribReader(NORWAY).to_table(names="camel")  # type: ignore[arg-type]


# ---- GRIB -------------------------------------------------------------------------------------------------------------


def test_get_data():
    assert sorted(message().get_data().column_names) == sorted(LEGACY_GRID)
    v1 = message().get_data(names="v1")
    assert sorted(v1.column_names) == sorted(V1_GRID)
    legacy = message().get_data(names="legacy")
    assert v1.column("value").equals(legacy.column("Values"))
    assert v1.column("latitude").equals(legacy.column("Latitudes"))


def test_module_setting_and_per_call_override():
    gribtoarrow.set_column_names("v1")
    assert sorted(message().get_data().column_names) == sorted(V1_GRID)
    assert sorted(message().get_data(names="legacy").column_names) == sorted(LEGACY_GRID)
    gribtoarrow.set_column_names("legacy")
    with gribtoarrow.column_names("v1"):
        assert "latitude" in GribReader(NORWAY).to_table().column_names
        assert "Latitudes" in GribReader(NORWAY).to_table(names="legacy").column_names


def test_to_table():
    legacy = GribReader(NORWAY).where(variable="10u").to_table()
    v1 = GribReader(NORWAY).where(variable="10u").to_table(names="v1")
    assert set(LEGACY_GRID) <= set(legacy.column_names)
    assert set(V1_GRID) <= set(v1.column_names)
    assert not set(LEGACY_GRID) & set(v1.column_names)
    assert v1.num_rows == legacy.num_rows
    assert v1.column("value").equals(legacy.column("Values"))


def test_with_locations():
    legacy = located().to_table()
    v1 = located().to_table(names="v1")
    assert {"nearestlatitude", "nearestlongitude", "value", "lat", "lon", "surrogate_key"} <= set(legacy.column_names)
    assert {"latitude", "longitude", "value", "lat", "lon", "surrogate_key"} <= set(v1.column_names)
    assert not {"nearestlatitude", "nearestlongitude"} & set(v1.column_names)
    assert v1.column("latitude").equals(legacy.column("nearestlatitude"))
    assert v1.column("longitude").equals(legacy.column("nearestlongitude"))
    # the location the caller passed in is untouched
    assert v1.column("lat").equals(legacy.column("lat"))
    assert v1.column("surrogate_key").equals(legacy.column("surrogate_key"))
    m = next(iter(located()))
    assert "latitude" in m.get_data_with_locations(names="v1").column_names
    assert "nearestlatitude" in m.get_data_with_locations().column_names


def test_with_shapes():
    legacy = shaped().to_table()
    v1 = shaped().to_table(names="v1")
    assert {"latitude", "longitude", "value"} <= set(legacy.column_names)
    assert v1.equals(legacy)
    m = next(iter(shaped()))
    assert m.get_data_in_shapes(names="v1").equals(m.get_data_in_shapes(names="legacy"))


def test_all_paths_share_the_columns_under_v1():
    wanted = {"latitude", "longitude", "value"}
    with gribtoarrow.column_names("v1"):
        for table in (GribReader(NORWAY).to_table(), located().to_table(), shaped().to_table()):
            assert wanted <= set(table.column_names)
            assert len(set(table.column_names)) == len(table.column_names)


def test_collision_with_a_pass_through_column():
    clash = pa.table({"lat": [58.0], "lon": [7.5], "latitude": [1.0]})
    GribReader(NORWAY).with_locations(clash).to_table()  # legacy is fine
    with pytest.raises(ValueError, match="'latitude'"):
        GribReader(NORWAY).with_locations(clash).to_table(names="v1")
    with pytest.raises(ValueError, match="'latitude'"):
        message_with(clash).get_data_with_locations(names="v1")
    clash = pa.table({"lat": [58.0], "lon": [7.5], "longitude": [1.0]})
    with pytest.raises(ValueError, match="'longitude'"):
        GribReader(NORWAY).with_locations(clash).to_table(names="v1")


def test_pycapsule_stream_follows_the_module_setting():
    def names_of(m):
        return pa.RecordBatchReader.from_stream(m).schema.names

    assert sorted(names_of(message())) == sorted(LEGACY_GRID)
    with gribtoarrow.column_names("v1"):
        assert sorted(names_of(message())) == sorted(V1_GRID)
        assert sorted(pa.table(message()).column_names) == sorted(V1_GRID)


def test_empty_table():
    empty = GribReader(NORWAY).where(variable="nothing").to_table(names="v1")
    assert empty.num_rows == 0


# ---- Parquet ----------------------------------------------------------------------------------------------------------


def test_to_parquet_long(tmp_path):
    out = tmp_path / "v1.parquet"
    GribReader(NORWAY).where(variable="10u").to_parquet(out, single_file=True, names="v1")
    assert set(V1_GRID) <= set(pq.read_table(out).column_names)
    out = tmp_path / "dataset"
    GribReader(NORWAY).where(variable="10u").to_parquet(out, names="v1", float32=True)
    table = pq.read_table(out)
    assert set(V1_GRID) <= set(table.column_names)
    assert table.schema.field("value").type == pa.float32()
    out = tmp_path / "legacy"
    GribReader(NORWAY).where(variable="10u").to_parquet(out)
    assert set(LEGACY_GRID) <= set(pq.read_table(out).column_names)


def test_to_parquet_module_setting(tmp_path):
    with gribtoarrow.column_names("v1"):
        GribReader(NORWAY).where(variable="10u").to_parquet(tmp_path / "a", single_file=True)
        located().to_parquet(tmp_path / "b", single_file=True)
    assert "value" in pq.read_table(tmp_path / "a").column_names
    assert {"latitude", "longitude", "lat"} <= set(pq.read_table(tmp_path / "b").column_names)


def test_to_parquet_normalized(tmp_path):
    out = tmp_path / "norm"
    GribReader(NORWAY).where(variable="10u").to_parquet(out, layout="normalized", names="v1")
    grid = pq.read_table(out / "grid")
    values = pq.read_table(out / "values")
    assert {"grid_id", "point", "latitude", "longitude"} <= set(grid.column_names)
    assert {"grid_id", "point", "value"} <= set(values.column_names)
    assert "Values" not in values.column_names


def test_to_parquet_collision(tmp_path):
    clash = pa.table({"lat": [58.0], "lon": [7.5], "latitude": [1.0]})
    with pytest.raises(ValueError, match="'latitude'"):
        GribReader(NORWAY).with_locations(clash).to_parquet(tmp_path / "x", names="v1")
    assert not (tmp_path / "x").exists()


# ---- geometry ---------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("encoding", ["point", "wkb"])
def test_geometry_under_v1(encoding):
    legacy = GribReader(NORWAY).where(variable="10u").to_table(geometry=encoding)
    v1 = GribReader(NORWAY).where(variable="10u").to_table(geometry=encoding, names="v1")
    assert v1.column("geometry").equals(legacy.column("geometry"))
    assert v1.schema.metadata == legacy.schema.metadata
    # geometry added to a v1 table afterwards
    plain = GribReader(NORWAY).where(variable="10u").to_table(names="v1")
    assert geometry.add_geometry(plain, encoding).column("geometry").equals(legacy.column("geometry"))


@pytest.mark.parametrize("point", ["location", "grid"])
def test_geometry_point_with_locations_under_v1(point):
    legacy = located().to_table(geometry="point", geometry_point=point)
    v1 = located().to_table(geometry="point", geometry_point=point, names="v1")
    assert v1.column("geometry").equals(legacy.column("geometry"))
    # add_geometry of a plain v1 location table: the grid point is the default, the location is given explicitly
    plain = located().to_table(names="v1")
    if point == "grid":
        assert geometry.add_geometry(plain, "point").column("geometry").equals(legacy.column("geometry"))
    else:
        by_name = geometry.add_geometry(plain, "point", latitude="lat", longitude="lon")
        assert by_name.column("geometry").equals(legacy.column("geometry"))


def test_geometry_parquet_under_v1(tmp_path):
    out = tmp_path / "g"
    GribReader(NORWAY).where(variable="10u").to_parquet(out, layout="normalized", geometry="wkb", names="v1")
    grid = pq.read_table(out / "grid")
    assert {"latitude", "longitude", "geometry"} <= set(grid.column_names)


# ---- wind -------------------------------------------------------------------------------------------------------------


def test_wind_under_v1():
    legacy = wind(GribReader(NORWAY))
    v1 = wind(GribReader(NORWAY), names="v1")
    assert "Latitudes" in legacy.column_names
    assert {"latitude", "longitude"} <= set(v1.column_names)
    assert v1.column("wind_speed").equals(legacy.column("wind_speed"))
    with gribtoarrow.column_names("v1"):
        assert "latitude" in wind(GribReader(NORWAY)).column_names
        # a v1 table as input
        table = GribReader(NORWAY).to_table()
        assert "value" in table.column_names
        assert wind(table).column("wind_speed").equals(legacy.column("wind_speed"))


def test_wind_locations_and_shapes_under_v1():
    out = wind(located(), names="v1")
    assert {"lat", "lon", "latitude", "longitude"} <= set(out.column_names)
    out = wind(shaped(), names="v1")
    assert {"shape_id", "latitude", "longitude"} <= set(out.column_names)


# ---- Zarr -------------------------------------------------------------------------------------------------------------


@needs_zarr
def test_zarr_get_data_and_to_table():
    field = next(iter(ZarrReader(STORE)))
    assert sorted(field.get_data().column_names) == sorted(LEGACY_GRID)
    assert sorted(field.get_data(names="v1").column_names) == sorted(V1_GRID)
    v1 = ZarrReader(STORE).to_table(names="v1")
    assert set(V1_GRID) <= set(v1.column_names)
    assert set(LEGACY_GRID) <= set(ZarrReader(STORE).to_table().column_names)
    with gribtoarrow.column_names("v1"):
        assert sorted(pa.table(field).column_names) == sorted(V1_GRID)
        assert set(V1_GRID) <= set(ZarrReader(STORE).to_table().column_names)


@needs_zarr
def test_zarr_locations_and_extract_points():
    legacy = ZarrReader(STORE).with_locations(ZARR_LOCATIONS).to_table()
    v1 = ZarrReader(STORE).with_locations(ZARR_LOCATIONS).to_table(names="v1")
    assert "nearestlatitude" in legacy.column_names
    assert {"latitude", "longitude", "lat", "lon"} <= set(v1.column_names)
    assert v1.column("latitude").equals(legacy.column("nearestlatitude"))
    extracted = ZarrReader(STORE).extract_points(ZARR_LOCATIONS, names="v1")
    assert extracted.equals(v1)
    assert "nearestlatitude" in ZarrReader(STORE).extract_points(ZARR_LOCATIONS).column_names
    with gribtoarrow.column_names("v1"):
        assert "latitude" in ZarrReader(STORE).extract_points(ZARR_LOCATIONS).column_names
        # the candidates path (neighbours) as well
        many = ZarrReader(STORE).extract_points(ZARR_LOCATIONS, neighbours=2)
        assert {"latitude", "rank"} <= set(many.column_names)


@needs_zarr
def test_zarr_shapes_and_collision():
    legacy = ZarrReader(STORE).extract_shapes({"a": ZARR_BOX}, names="legacy")
    v1 = ZarrReader(STORE).extract_shapes({"a": ZARR_BOX}, names="v1")
    assert {"latitude", "longitude", "value"} <= set(legacy.column_names)
    assert v1.equals(legacy)
    clash = pa.table({"lat": [10.0], "lon": [30.0], "longitude": [1.0]})
    with pytest.raises(ValueError, match="'longitude'"):
        ZarrReader(STORE).extract_points(clash, names="v1")


@needs_zarr
def test_zarr_geometry_parquet_and_empty(tmp_path):
    legacy = ZarrReader(STORE).to_table(geometry="point")
    v1 = ZarrReader(STORE).to_table(geometry="point", names="v1")
    assert v1.column("geometry").equals(legacy.column("geometry"))
    ZarrReader(STORE).to_parquet(tmp_path / "z", names="v1")
    assert set(V1_GRID) <= set(pq.read_table(tmp_path / "z").column_names)
    empty = ZarrReader(STORE).where(variable="nothing").to_table(names="v1")
    assert set(V1_GRID) <= set(empty.column_names)
