"""A reader with locations (or shapes) whose ``where`` matches no field gives an empty table with the columns, order and
types of a non-empty result for the same options, not only the identifying columns."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from arrow_versions import read_types

from gribtoarrow import GribReader, ZarrReader, _core

HERE = Path(__file__).resolve().parent
GRIB = HERE / "ecmwfaifs0h.grib"

OPTIONS = [
    pytest.param({}, id="default"),
    pytest.param({"nearest": "valid"}, id="valid"),
    pytest.param({"neighbours": 4}, id="neighbours"),
    pytest.param({"neighbours": 4, "interpolate": "idw"}, id="idw"),
    pytest.param({"local_time": True}, id="local_time"),
    pytest.param({"neighbours": 4, "local_time": True}, id="neighbours_local_time"),
]

BOX = {
    "box": {
        "type": "Polygon",
        "coordinates": [[[0, 40], [10, 40], [10, 50], [0, 50], [0, 40]]],
    }
}


@pytest.fixture
def locations_csv(tmp_path):
    path = tmp_path / "locations.csv"
    path.write_text("name,lat,lon\nLondon,51.5,-0.12\nParis,48.85,2.35\n")
    return path


def _reader(locations, options):
    return GribReader(str(GRIB)).with_locations(locations, **options)


def _assert_same_schema(empty: pa.Table, full: pa.Table):
    assert full.num_rows > 0
    assert empty.num_rows == 0
    assert empty.column_names == full.column_names
    assert read_types(empty.schema) == read_types(full.schema)  # see tests/arrow_versions.py


@pytest.mark.parametrize("options", OPTIONS)
def test_empty_grib_location_result_has_the_columns_of_a_full_one(
    locations_csv, options
):
    if options.get("local_time"):
        pytest.importorskip("tzfpy")
    full = _reader(locations_csv, options).where(variable="2t").to_table()
    empty = (
        _reader(locations_csv, options).where(variable="no_such_variable").to_table()
    )
    _assert_same_schema(empty, full)
    assert "value" in empty.column_names
    assert ("rank" in empty.column_names) == (
        options.get("neighbours", 1) > 1 and "interpolate" not in options
    )
    assert ("local_datetime" in empty.column_names) == bool(options.get("local_time"))


@pytest.mark.parametrize("names", ["legacy", "v1"])
def test_empty_grib_location_result_is_renamed_too(locations_csv, names):
    full = _reader(locations_csv, {}).where(variable="2t").to_table(names=names)
    empty = (
        _reader(locations_csv, {})
        .where(variable="no_such_variable")
        .to_table(names=names)
    )
    _assert_same_schema(empty, full)


@pytest.mark.parametrize("geometry", ["point", "wkb"])
def test_empty_grib_location_result_with_geometry(locations_csv, geometry):
    full = _reader(locations_csv, {}).where(variable="2t").to_table(geometry=geometry)
    empty = (
        _reader(locations_csv, {})
        .where(variable="no_such_variable")
        .to_table(geometry=geometry)
    )
    _assert_same_schema(empty, full)


@pytest.mark.parametrize("options", OPTIONS)
def test_empty_grib_location_parquet_file_has_the_full_schema(
    locations_csv, tmp_path, options
):
    if options.get("local_time"):
        pytest.importorskip("tzfpy")
    full = _reader(locations_csv, options).where(variable="2t").to_table()
    path = tmp_path / "empty.parquet"
    _reader(locations_csv, options).where(variable="no_such_variable").to_parquet(
        path, single_file=True
    )
    written = pq.read_table(path)
    _assert_same_schema(written, full)


def test_empty_grib_without_locations_keeps_its_schema():
    empty = GribReader(str(GRIB)).where(variable="no_such_variable").to_table()
    assert empty.num_rows == 0
    assert empty.column_names == [
        "message_id",
        "shortName",
        "parameterId",
        "step",
        "startStep",
        "level",
        "typeOfLevel",
        "datetime",
        "Latitudes",
        "Longitudes",
        "Values",
    ]


def test_with_locations_false_on_a_reader_with_locations_gives_the_grid_columns(
    locations_csv,
):
    empty = (
        _reader(locations_csv, {})
        .where(variable="no_such_variable")
        .to_table(with_locations=False)
    )
    plain = GribReader(str(GRIB)).where(variable="no_such_variable").to_table()
    assert empty.schema == plain.schema


@pytest.mark.parametrize("cells", ["centre", "fraction"])
def test_empty_grib_shape_result_has_the_columns_of_a_full_one(cells):
    full = (
        GribReader(str(GRIB))
        .with_shapes(BOX, cells=cells)
        .where(variable="2t")
        .to_table()
    )
    empty = (
        GribReader(str(GRIB))
        .with_shapes(BOX, cells=cells)
        .where(variable="no_such_variable")
        .to_table()
    )
    _assert_same_schema(empty, full)


# ---- Zarr ----------------------------------------------------------------------------------------------------------

zarr_only = pytest.mark.skipif(
    not hasattr(_core, "ZarrArray"), reason="built without Zarr support"
)


@pytest.fixture(scope="module")
def zarr_store(tmp_path_factory):
    from test_location_options import _write_zarr

    lat = [40.0 + i for i in range(15)]
    lon = [-5.0 + i for i in range(15)]
    values = [float(i) for i in range(len(lat) * len(lon))]
    return _write_zarr(
        tmp_path_factory.mktemp("zarr") / "grid.zarr", lat, lon, values, 6371229.0
    )


@zarr_only
@pytest.mark.parametrize("options", OPTIONS)
def test_empty_zarr_location_result_has_the_columns_of_a_full_one(
    zarr_store, locations_csv, options
):
    if options.get("local_time"):
        pytest.importorskip("tzfpy")
    full = (
        ZarrReader(zarr_store)
        .with_locations(locations_csv, **options)
        .where(variable="sst")
        .to_table()
    )
    empty = (
        ZarrReader(zarr_store)
        .with_locations(locations_csv, **options)
        .where(variable="nope")
        .to_table()
    )
    _assert_same_schema(empty, full)
    full = ZarrReader(zarr_store).extract_points(
        locations_csv, variable="sst", **options
    )
    empty = ZarrReader(zarr_store).extract_points(
        locations_csv, variable="nope", **options
    )
    _assert_same_schema(empty, full)


@zarr_only
@pytest.mark.parametrize("cells", ["centre", "fraction"])
def test_empty_zarr_shape_result_has_the_columns_of_a_full_one(zarr_store, cells):
    full = ZarrReader(zarr_store).extract_shapes(BOX, cells=cells, variable="sst")
    empty = ZarrReader(zarr_store).extract_shapes(BOX, cells=cells, variable="nope")
    _assert_same_schema(empty, full)
