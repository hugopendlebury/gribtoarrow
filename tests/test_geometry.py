"""gribtoarrow.geometry and the ``geometry=`` option of to_table / to_parquet / extract_*: GeoArrow point and WKB
columns, longitude wrapping, null points, GeoParquet metadata (issue #12)."""

import json
import os
import struct
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from gribtoarrow import GribReader, ZarrReader, _core, geometry
from gribtoarrow.geometry import add_geometry, geometry_field, points

HERE = Path(__file__).resolve().parent
GRIB = str(HERE / "multi_version_multi_grids.grib")
SHAPES = str(HERE / "data" / "shapes" / "basic.geojson")
STORE = str(HERE / "data" / "zarr" / "stores" / "era5_like_v2.zarr")
CITIES = pa.table({"name": ["London", "Oslo"], "lat": [51.51, 59.91], "lon": [-0.13, 10.75]})
CRS = {"crs": "OGC:CRS84", "crs_type": "authority_code"}

needs_zarr = pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")


def _wkb_point(blob):
    order, kind, x, y = struct.unpack("<BIdd", blob)
    assert (order, kind) == (1, 1)
    return x, y


def _xy(column, encoding):
    values = column.to_pylist()
    if encoding == "point":
        return [None if v is None else (v["x"], v["y"]) for v in values]
    return [None if v is None else _wkb_point(v) for v in values]


def _wrapped(lon):
    return ((lon + 180.0) % 360.0) - 180.0


def _flat(pairs):
    return [c for pair in pairs for c in pair]


def _assert_points(column, encoding, lat, lon):
    """The geometry holds (wrapped longitude, latitude) of every row."""
    expected = [(_wrapped(x), y) for y, x in zip(lat.to_pylist(), lon.to_pylist())]
    assert _flat(_xy(column, encoding)) == pytest.approx(_flat(expected))


def _geo(schema):
    return json.loads(schema.metadata[b"geo"])


# -- the helpers -------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("encoding", ["point", "wkb"])
def test_points_values_wrap_and_nulls(encoding):
    lat = pa.array([10.0, -45.5, None, 30.0, 0.0])
    lon = pa.array([190.0, 359.75, 5.0, None, -180.0])
    got = _xy(points(lat, lon, encoding), encoding)
    assert got == [(-170.0, 10.0), (-0.25, -45.5), None, None, (-180.0, 0.0)]


@pytest.mark.parametrize("encoding", ["point", "wkb"])
def test_points_without_wrap_keep_longitudes(encoding):
    got = _xy(points(pa.array([1.0]), pa.array([300.0]), encoding, wrap=False), encoding)
    assert got == [(300.0, 1.0)]


def test_points_from_chunked_and_offset_arrays():
    lat = pa.chunked_array([[1.0, 2.0], [3.0]])
    lon = pa.array([0.0, 10.0, 20.0, 30.0]).slice(1)  # an offset into its buffer
    assert _xy(points(lat, lon, "wkb"), "wkb") == [(10.0, 1.0), (20.0, 2.0), (30.0, 3.0)]
    assert _xy(points(lat, lon, "point"), "point") == [(10.0, 1.0), (20.0, 2.0), (30.0, 3.0)]


def test_wkb_matches_shapely():
    shapely = pytest.importorskip("shapely")
    lat = pa.array([51.5, -33.9, 0.0])
    lon = pa.array([-0.1, 151.2, 0.0])
    decoded = shapely.from_wkb(points(lat, lon, "wkb").to_pylist())
    assert [(g.x, g.y) for g in decoded] == [(-0.1, 51.5), (151.2, -33.9), (0.0, 0.0)]


def test_points_rejects_bad_input():
    with pytest.raises(ValueError, match="'point' or 'wkb'"):
        points(pa.array([1.0]), pa.array([1.0]), "wkt")
    with pytest.raises(ValueError, match="differ in length"):
        points(pa.array([1.0]), pa.array([1.0, 2.0]))


@pytest.mark.parametrize("encoding, storage", [("point", "struct"), ("wkb", "binary")])
def test_geometry_field_metadata(encoding, storage):
    field = geometry_field(encoding)
    assert field.name == "geometry"
    assert field.metadata[b"ARROW:extension:name"] == f"geoarrow.{encoding}".encode()
    assert json.loads(field.metadata[b"ARROW:extension:metadata"]) == CRS
    assert storage in str(field.type)
    assert geometry_field("wkb", large=True).type == pa.large_binary()


@pytest.mark.parametrize(
    "columns, used",
    [
        ({"Latitudes": [1.0], "Longitudes": [2.0], "lat": [9.0], "lon": [9.0]}, (2.0, 1.0)),
        ({"latitude": [3.0], "longitude": [4.0], "lat": [9.0], "lon": [9.0]}, (4.0, 3.0)),
        ({"lat": [5.0], "lon": [6.0], "nearestlatitude": [9.0], "nearestlongitude": [9.0]}, (6.0, 5.0)),
    ],
)
def test_add_geometry_finds_the_coordinates(columns, used):
    table = add_geometry(pa.table(columns), "point")
    assert _xy(table["geometry"], "point") == [used]


def test_add_geometry_point_chooses_in_a_location_table():
    table = pa.table({"lat": [5.0], "lon": [6.0], "nearestlatitude": [5.5], "nearestlongitude": [6.25]})
    assert _xy(add_geometry(table, "point")["geometry"], "point") == [(6.0, 5.0)]
    assert _xy(add_geometry(table, "wkb", point="grid")["geometry"], "wkb") == [(6.25, 5.5)]


def test_add_geometry_ignores_a_latitude_pass_through_column_of_the_locations():
    # the locations of with_locations may carry their own "latitude" / "longitude": the location table's lat / lon win
    table = pa.table({
        "latitude": [80.0], "longitude": [80.0], "lat": [5.0], "lon": [6.0],
        "nearestlatitude": [5.5], "nearestlongitude": [6.25],
    })
    assert _xy(add_geometry(table, "point")["geometry"], "point") == [(6.0, 5.0)]
    assert _xy(add_geometry(table, "point", point="grid")["geometry"], "point") == [(6.25, 5.5)]


def test_add_geometry_point_has_no_effect_on_grid_tables_and_explicit_columns():
    grid = pa.table({"Latitudes": [1.0], "Longitudes": [2.0]})
    assert _xy(add_geometry(grid, "point", point="grid")["geometry"], "point") == [(2.0, 1.0)]
    located = pa.table({"lat": [5.0], "lon": [6.0], "nearestlatitude": [5.5], "nearestlongitude": [6.25]})
    out = add_geometry(located, "point", point="grid", latitude="lat", longitude="lon")
    assert _xy(out["geometry"], "point") == [(6.0, 5.0)]
    with pytest.raises(ValueError, match="'location' or 'grid'"):
        add_geometry(grid, "point", point="station")


def test_add_geometry_explicit_columns_name_and_metadata():
    table = pa.table({"y": [1.0], "x": [2.0]}).replace_schema_metadata({b"other": b"kept"})
    out = add_geometry(table, "wkb", latitude="y", longitude="x", name="geom")
    assert out.column_names == ["y", "x", "geom"]
    assert out.schema.metadata[b"other"] == b"kept"
    assert _geo(out.schema) == {
        "version": "1.0.0",
        "primary_column": "geom",
        "columns": {"geom": {"encoding": "WKB", "geometry_types": ["Point"]}},
    }
    assert _geo(add_geometry(table, "point", latitude="y", longitude="x").schema)["columns"]["geometry"][
        "encoding"
    ] == "point"


def test_add_geometry_errors():
    with pytest.raises(ValueError, match="no coordinate columns"):
        add_geometry(pa.table({"a": [1.0]}))
    with pytest.raises(ValueError, match="both latitude= and longitude="):
        add_geometry(pa.table({"y": [1.0]}), latitude="y")
    with pytest.raises(ValueError, match="already has a column"):
        add_geometry(pa.table({"lat": [1.0], "lon": [1.0], "geometry": [0]}))


def test_add_geometry_empty_table():
    out = add_geometry(pa.table({"lat": pa.array([], pa.float64()), "lon": pa.array([], pa.float64())}), "wkb")
    assert out.num_rows == 0 and out.schema.field("geometry").type == pa.binary()


def test_module_is_exported():
    import gribtoarrow

    assert gribtoarrow.geometry is geometry


# -- readers -----------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("encoding", ["point", "wkb"])
def test_to_table_geometry_is_the_grid_point(encoding):
    plain = GribReader(GRIB).to_table()
    table = GribReader(GRIB).to_table(geometry=encoding)
    assert table.column_names == [*plain.column_names, "geometry"]
    assert table.drop_columns(["geometry"]).equals(plain.replace_schema_metadata(table.schema.metadata))
    _assert_points(table["geometry"], encoding, table["Latitudes"], table["Longitudes"])
    assert table.schema.field("geometry").metadata[b"ARROW:extension:name"] == f"geoarrow.{encoding}".encode()
    assert _geo(table.schema)["primary_column"] == "geometry"


def test_to_table_with_locations_uses_the_location():
    table = GribReader(GRIB).with_locations(CITIES).to_table(geometry="point")
    assert table.num_rows > 0
    got = set(_xy(table["geometry"], "point"))
    assert got <= {(-0.13, 51.51), (10.75, 59.91)}
    assert len(got) == 2


@pytest.mark.parametrize(
    "options",
    [{}, {"neighbours": 3}, {"neighbours": 3, "interpolate": "idw"}, {"nearest": "valid"}],
)
def test_to_table_with_locations_grid_point(options):
    table = GribReader(GRIB).with_locations(CITIES, **options).to_table(geometry="wkb", geometry_point="grid")
    assert table.num_rows > 0
    _assert_points(table["geometry"], "wkb", table["nearestlatitude"], table["nearestlongitude"])
    station = GribReader(GRIB).with_locations(CITIES, **options).to_table(geometry="wkb")
    assert set(_xy(station["geometry"], "wkb")) == {(-0.13, 51.51), (10.75, 59.91)}


def test_grid_point_is_null_where_no_grid_point_was_found():
    table = (
        GribReader(GRIB)
        .with_locations(CITIES, nearest="valid", max_distance=0.001)
        .to_table(geometry="point", geometry_point="grid")
    )
    missing = pc.is_null(table["nearestlatitude"])
    assert pc.any(missing).as_py()
    assert pc.is_null(table["geometry"]).equals(missing)
    station = GribReader(GRIB).with_locations(CITIES, nearest="valid", max_distance=0.001).to_table(geometry="point")
    assert station["geometry"].null_count == 0


def test_shapes_ignore_geometry_point():
    grid = GribReader(GRIB).with_shapes(SHAPES, label="name").to_table(geometry="wkb", geometry_point="grid")
    default = GribReader(GRIB).with_shapes(SHAPES, label="name").to_table(geometry="wkb")
    assert grid.num_rows > 0 and grid.equals(default)


def test_to_parquet_geometry_point(tmp_path):
    reader = GribReader(GRIB).with_locations(CITIES)
    reader.to_parquet(tmp_path / "g.parquet", single_file=True, geometry="wkb", geometry_point="grid")
    written = pq.read_table(tmp_path / "g.parquet")
    _assert_points(written["geometry"], "wkb", written["nearestlatitude"], written["nearestlongitude"])


def test_to_table_with_shapes_uses_the_grid_point():
    table = GribReader(GRIB).with_shapes(SHAPES, label="name").to_table(geometry="wkb")
    assert table.num_rows > 0
    _assert_points(table["geometry"], "wkb", table["latitude"], table["longitude"])


def test_to_table_geometry_with_no_messages_keeps_the_column():
    table = GribReader(GRIB).where(variable="no such variable").to_table(geometry="point")
    assert table.num_rows == 0 and "geometry" in table.column_names


def test_invalid_geometry_raises_before_reading(tmp_path):
    with pytest.raises(ValueError, match="'point' or 'wkb'"):
        GribReader(GRIB).to_table(geometry=True)
    with pytest.raises(ValueError, match="'point' or 'wkb'"):
        GribReader(GRIB).to_parquet(tmp_path / "out", geometry="geojson")
    assert not os.path.exists(tmp_path / "out")
    with pytest.raises(ValueError, match="'location' or 'grid'"):
        GribReader(GRIB).to_table(geometry="point", geometry_point="nearest")
    with pytest.raises(ValueError, match="'location' or 'grid'"):
        GribReader(GRIB).to_parquet(tmp_path / "out", geometry="wkb", geometry_point="station")
    assert not os.path.exists(tmp_path / "out")


def test_polars_keeps_the_extension_type():
    df = pl.from_arrow(GribReader(GRIB).to_table(geometry="point"))
    assert "geoarrow.point" in str(df.schema["geometry"])


# -- Parquet -----------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("encoding", ["point", "wkb"])
def test_to_parquet_writes_geoparquet(tmp_path, encoding):
    result = GribReader(GRIB).to_parquet(tmp_path / "out", geometry=encoding, max_workers=4)
    assert result.files
    for name in result.files:
        schema = pq.read_schema(name)
        assert _geo(schema)["columns"]["geometry"]["encoding"] == ("WKB" if encoding == "wkb" else "point")
        assert schema.field("geometry").metadata[b"ARROW:extension:name"] == f"geoarrow.{encoding}".encode()
    written = pq.read_table(tmp_path / "out", partitioning=None).sort_by("message_id")
    expected = GribReader(GRIB).to_table(geometry=encoding)
    assert written["geometry"].to_pylist() == expected["geometry"].to_pylist()


def test_to_parquet_partitioned_and_single_file(tmp_path):
    result = GribReader(GRIB).to_parquet(tmp_path / "parts", geometry="wkb", partition_by=["shortName"])
    assert all(b"geo" in pq.read_schema(f).metadata for f in result.files)
    single = GribReader(GRIB).to_parquet(tmp_path / "one.parquet", single_file=True, geometry="point")
    assert _geo(pq.read_schema(single.path))["columns"]["geometry"]["encoding"] == "point"


def test_to_parquet_empty_single_file_has_the_geometry(tmp_path):
    result = GribReader(GRIB).where(variable="none").to_parquet(tmp_path / "e.parquet", single_file=True, geometry="wkb")
    schema = pq.read_schema(result.path)
    assert "geometry" in schema.names and b"geo" in schema.metadata


def test_to_parquet_normalized_puts_the_geometry_on_the_grid(tmp_path):
    GribReader(GRIB).to_parquet(tmp_path / "n", layout="normalized", geometry="wkb")
    grid = pq.read_table(tmp_path / "n" / "grid")
    values = pq.read_table(tmp_path / "n" / "values")
    assert "geometry" in grid.column_names and "geometry" not in values.column_names
    _assert_points(grid["geometry"], "wkb", grid["Latitudes"], grid["Longitudes"])
    assert b"geo" in pq.read_schema(next((tmp_path / "n" / "grid").iterdir())).metadata


def test_wkb_column_is_not_dictionary_encoded(tmp_path):
    result = GribReader(GRIB).to_parquet(tmp_path / "w", geometry="wkb", max_workers=1)
    metadata = pq.ParquetFile(result.files[0]).metadata
    i = metadata.schema.names.index("geometry")
    encodings = metadata.row_group(0).column(i).encodings
    assert not any("DICTIONARY" in e for e in encodings)


# -- Zarr --------------------------------------------------------------------------------------------------------


@needs_zarr
@pytest.mark.parametrize("encoding", ["point", "wkb"])
def test_zarr_to_table_and_extract(encoding):
    reader = ZarrReader(STORE, variables="2m_temperature")
    table = reader.to_table(geometry=encoding)
    _assert_points(table["geometry"], encoding, table["Latitudes"], table["Longitudes"])

    located = ZarrReader(STORE).extract_points(CITIES, variables="2m_temperature", geometry=encoding)
    assert set(_xy(located["geometry"], encoding)) == {(-0.13, 51.51), (10.75, 59.91)}
    assert b"geo" in located.schema.metadata

    grid = ZarrReader(STORE).extract_points(CITIES, variables="2m_temperature", geometry=encoding, geometry_point="grid")
    _assert_points(grid["geometry"], encoding, grid["nearestlatitude"], grid["nearestlongitude"])

    inside = ZarrReader(STORE).extract_shapes(SHAPES, variables="2m_temperature", label="name", geometry=encoding)
    _assert_points(inside["geometry"], encoding, inside["latitude"], inside["longitude"])


@needs_zarr
def test_zarr_extract_without_geometry_is_unchanged():
    plain = ZarrReader(STORE).extract_points(CITIES, variables="2m_temperature")
    assert "geometry" not in plain.column_names
    assert not (plain.schema.metadata or {}).get(b"geo")


def test_longitudes_in_range_after_wrap():
    table = GribReader(GRIB).to_table(geometry="point")
    x = pc.struct_field(table["geometry"], "x")
    low, high = pc.min_max(x).values()
    assert low.as_py() >= -180.0 and high.as_py() < 180.0
