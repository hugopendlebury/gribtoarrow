"""The code of the README sections "Station helpers" and "Selecting regions with shapes", run on the test fixtures.

Each test follows one example of the README (the fixture paths are those the README uses, relative to the repository
root). Optional dependencies are skipped when they are missing: tzfpy (timezones), pyshp (shapefiles), shapely (WKT),
polars and duckdb (the area-weighted mean recipes).
"""

import math
from pathlib import Path

import pyarrow as pa
import pytest

from gribtoarrow import GribReader, NearestIndex, ZarrReader, _core

TESTS = Path(__file__).resolve().parent
GRIB = str(TESTS / "ecmwfaifs0h.grib")
MASKED = str(TESTS / "missing_values.grib")
BASIC = str(TESTS / "data" / "shapes" / "basic.geojson")
ZARR = str(TESTS / "data" / "zarr" / "stores" / "era5_like_v2.zarr")

needs_zarr = pytest.mark.skipif(
    not hasattr(_core, "ZarrArray"), reason="built without Zarr support"
)


def first_message_table(reader):
    return next(iter(reader)).get_data_with_locations()


# ---- Station helpers ------------------------------------------------------------------------------------------------


def test_nearest_valid_gives_the_nearest_cell_with_a_value():
    # a coastal station whose nearest cell is masked (land in a sea only field)
    stations = pa.table({"name": ["coastal station"], "lat": [51.05], "lon": [2.55]})

    cell = first_message_table(GribReader(MASKED).with_locations(stations))
    valid = first_message_table(
        GribReader(MASKED).with_locations(stations, nearest="valid")
    )

    assert cell.column("value").to_pylist() == [None]
    assert valid.column("value").to_pylist()[0] is not None
    assert valid.column("distance").to_pylist()[0] <= 75.0
    assert valid.column_names == cell.column_names


def test_nearest_valid_default_distance_is_75_km_and_max_distance_gives_null_rows():
    stations = pa.table({"name": ["coastal station"], "lat": [51.05], "lon": [2.55]})
    default = first_message_table(
        GribReader(MASKED).with_locations(stations, nearest="valid")
    )
    explicit = first_message_table(
        GribReader(MASKED).with_locations(stations, nearest="valid", max_distance=75)
    )
    assert default.equals(explicit)

    tight = first_message_table(
        GribReader(MASKED).with_locations(stations, nearest="valid", max_distance=5)
    )
    assert tight.column("value").to_pylist() == [None]
    assert tight.column("distance").to_pylist() == [None]


def test_neighbours_give_one_row_per_neighbour_with_rank():
    cities = pa.table(
        {"name": ["London", "Houston"], "lat": [51.51, 29.76], "lon": [-0.13, -95.37]}
    )
    table = first_message_table(GribReader(GRIB).with_locations(cities, neighbours=4))

    assert table.column_names[-1] == "rank"
    assert table.num_rows == 8
    for name in ["London", "Houston"]:
        rows = [r for r in table.to_pylist() if r["name"] == name]
        assert [r["rank"] for r in rows] == [1, 2, 3, 4]
        distances = [r["distance"] for r in rows]
        assert distances == sorted(distances)


def test_idw_gives_one_row_per_location_and_needs_two_neighbours():
    cities = pa.table(
        {"name": ["London", "Houston"], "lat": [51.51, 29.76], "lon": [-0.13, -95.37]}
    )
    table = first_message_table(
        GribReader(GRIB).with_locations(cities, neighbours=4, interpolate="idw")
    )
    assert table.num_rows == 2
    assert "rank" not in table.column_names

    # the mean of the values of the neighbours, weighted by 1 / distance ** 2
    neighbours = first_message_table(
        GribReader(GRIB).with_locations(cities, neighbours=4)
    )
    london = [r for r in neighbours.to_pylist() if r["name"] == "London"]
    weights = [1.0 / r["distance"] ** 2 for r in london]
    want = sum(w * r["value"] for w, r in zip(weights, london)) / sum(weights)
    got = [r["value"] for r in table.to_pylist() if r["name"] == "London"][0]
    assert math.isclose(got, want, rel_tol=1e-9)

    with pytest.raises(ValueError, match="needs neighbours >= 2"):
        GribReader(GRIB).with_locations(cities, neighbours=1, interpolate="idw")


def test_local_time_appends_timezone_and_local_datetime():
    pytest.importorskip("tzfpy")
    cities = pa.table(
        {"name": ["London", "Houston"], "lat": [51.51, 29.76], "lon": [-0.13, -95.37]}
    )
    table = first_message_table(
        GribReader(GRIB).with_locations(cities, local_time=True)
    )

    assert table.column_names[-2:] == ["timezone", "local_datetime"]
    rows = {r["name"]: r for r in table.to_pylist()}
    assert rows["London"]["timezone"] == "Europe/London"
    assert rows["Houston"]["timezone"] == "America/Chicago"
    # 2024-03-17 18:00 UTC is 13:00 in Houston (CDT, UTC-5) and 18:00 in London (GMT)
    assert rows["Houston"]["local_datetime"] == rows["Houston"]["datetime"].replace(
        hour=13
    )
    assert rows["London"]["local_datetime"] == rows["London"]["datetime"]


@needs_zarr
def test_local_time_on_zarr_has_the_grib_columns():
    pytest.importorskip("tzfpy")
    cities = pa.table({"name": ["London"], "lat": [51.51], "lon": [-0.13]})
    grib = first_message_table(GribReader(GRIB).with_locations(cities, local_time=True))
    zarr = ZarrReader(ZARR).extract_points(cities, local_time=True)
    assert zarr.column_names[-2:] == grib.column_names[-2:]


def test_timezones_lookup_and_to_local():
    pytest.importorskip("tzfpy")
    from datetime import datetime

    from gribtoarrow import timezones

    names = timezones.lookup([51.5054, 40.7128], [0.0235, -74.006])
    assert names.to_pylist() == ["Europe/London", "America/New_York"]

    utc = pa.array([datetime(2024, 7, 1, 9)], pa.timestamp("s"))
    assert timezones.to_local(utc, "Europe/London").to_pylist() == [
        datetime(2024, 7, 1, 10)
    ]

    utc = pa.array(
        [datetime(2024, 7, 1, 9), datetime(2024, 7, 1, 9)], pa.timestamp("s")
    )
    local = timezones.to_local(utc, names)
    assert local.to_pylist() == [datetime(2024, 7, 1, 10), datetime(2024, 7, 1, 5)]


def test_timezones_to_local_needs_no_tzfpy():
    from datetime import datetime

    from gribtoarrow import timezones

    utc = pa.array([datetime(2024, 1, 15, 12)], pa.timestamp("s"))
    assert timezones.to_local(utc, "Europe/Paris").to_pylist() == [
        datetime(2024, 1, 15, 13)
    ]


def test_nearest_index_query_k_is_nearest_first():
    grid = next(iter(GribReader(GRIB))).get_data()
    index = NearestIndex(
        grid["Latitudes"].combine_chunks(), grid["Longitudes"].combine_chunks()
    )
    rows = pa.table(index.query_k(pa.array([51.51]), pa.array([-0.13]), 3, 75.0))

    assert rows.column("query").to_pylist() == [0, 0, 0]
    assert rows.column("rank").to_pylist() == [0, 1, 2]
    distances = rows.column("distance").to_pylist()
    assert distances == sorted(distances)
    assert distances[0] < 10.0


# ---- Selecting regions with shapes ----------------------------------------------------------------------------------


def test_geojson_path_with_label_and_properties():
    table = (
        GribReader(GRIB).with_shapes(BASIC, label="name", properties=True).to_table()
    )

    assert table.column("shape").to_pylist()[0] == "A"
    assert {
        "shape_id",
        "shape",
        "name",
        "code",
        "latitude",
        "longitude",
        "value",
    } <= set(table.column_names)
    assert set(table.column("shape_id").to_pylist()) == {0, 1, 2, 3}
    assert set(table.column("shape").to_pylist()) == {"A", "B", "H", "M"}


def test_shapes_in_a_dict_mapping_use_the_keys_as_labels():
    square = {
        "type": "Polygon",
        "coordinates": [[[0, 0], [10, 0], [10, 10], [0, 10], [0, 0]]],
    }
    table = (
        GribReader(GRIB)
        .with_shapes({"box": square, "far": square}, if_empty="skip")
        .to_table()
    )
    assert set(table.column("shape").to_pylist()) == {"box", "far"}


def test_fraction_column_only_for_cells_fraction():
    centre = GribReader(GRIB).with_shapes(BASIC, label="name").to_table()
    assert "fraction" not in centre.column_names

    fraction = (
        GribReader(GRIB).with_shapes(BASIC, label="name", cells="fraction").to_table()
    )
    position = fraction.column_names.index("shape")
    assert fraction.column_names[position + 1] == "fraction"
    fractions = [f for f in fraction.column("fraction").to_pylist() if f is not None]
    assert all(0.0 < f <= 1.0 for f in fractions)


def test_touched_gives_border_cells_to_every_shape_they_overlap():
    centre = GribReader(GRIB).with_shapes(BASIC, label="name").to_table()
    touched = (
        GribReader(GRIB).with_shapes(BASIC, label="name", cells="touched").to_table()
    )
    assert touched.num_rows > centre.num_rows


def test_a_shared_edge_belongs_to_exactly_one_shape():
    left = {
        "type": "Polygon",
        "coordinates": [[[-10, 40], [10, 40], [10, 50], [-10, 50], [-10, 40]]],
    }
    right = {
        "type": "Polygon",
        "coordinates": [[[10, 40], [30, 40], [30, 50], [10, 50], [10, 40]]],
    }
    table = GribReader(GRIB).with_shapes([left, right], label=["L", "R"]).to_table()

    on_edge = [r for r in table.to_pylist() if r["longitude"] == 10.0]
    assert on_edge
    assert len({(r["latitude"], r["longitude"]) for r in on_edge}) == len(on_edge)


def test_if_empty_nearest_and_skip():
    tiny = {
        "type": "Polygon",
        "coordinates": [[[0.01, 0.01], [0.02, 0.01], [0.02, 0.02], [0.01, 0.01]]],
    }
    nearest = GribReader(GRIB).with_shapes({"tiny": tiny}).to_table()
    assert nearest.num_rows == 1
    assert nearest.column("shape").to_pylist() == ["tiny"]

    skipped = GribReader(GRIB).with_shapes({"tiny": tiny}, if_empty="skip").to_table()
    assert skipped.num_rows == 0
    assert "latitude" in skipped.column_names


def test_shapes_and_locations_cannot_be_combined():
    locations = pa.table({"lat": [51.5], "lon": [-0.1]})
    reader = GribReader(GRIB).with_shapes(BASIC)
    with pytest.raises(ValueError, match="can not be used together"):
        reader.with_locations(locations)
    reader = GribReader(GRIB).with_locations(locations)
    with pytest.raises(ValueError, match="can not be used together"):
        reader.with_shapes(BASIC)


def test_shapefile_needs_pyshp_and_reads_the_same_shapes():
    pytest.importorskip("shapefile")
    from_shp = (
        GribReader(GRIB)
        .with_shapes(str(TESTS / "data" / "shapes" / "basic.shp"), label="name")
        .to_table()
    )
    from_geojson = GribReader(GRIB).with_shapes(BASIC, label="name").to_table()
    assert from_shp.equals(from_geojson)


def test_wkt_needs_shapely():
    shapely = pytest.importorskip("shapely")
    square = shapely.geometry.box(0, 0, 10, 10)
    table = GribReader(GRIB).with_shapes(square.wkt, label=["box"]).to_table()
    assert set(table.column("shape").to_pylist()) == {"box"}


@needs_zarr
def test_zarr_with_shapes_and_extract_shapes_agree():
    shapes = {
        "type": "Polygon",
        "coordinates": [[[-10, 40], [10, 40], [10, 50], [-10, 50], [-10, 40]]],
    }
    from_reader = ZarrReader(ZARR).with_shapes(shapes, label=["box"]).to_table()
    extracted = ZarrReader(ZARR).extract_shapes(shapes, label=["box"])
    assert from_reader.equals(extracted)
    assert "shape" in extracted.column_names


@needs_zarr
def test_zarr_extract_shapes_for_one_variable():
    table = ZarrReader(ZARR).extract_shapes(
        BASIC, variables="2m_temperature", label="name"
    )
    assert set(table.column("shape").to_pylist()) == {"A", "B", "H", "M"}


def test_get_data_in_shapes_per_message():
    message = next(iter(GribReader(GRIB).with_shapes(BASIC, label="name")))
    table = message.get_data_in_shapes()
    assert table.column_names[:2] == ["shape_id", "shape"]


# ---- area-weighted means (the recipes of the README) ----------------------------------------------------------------


def reference_means(table, cells):
    """sum(v * f * cos(lat)) / sum(f * cos(lat)) per (message_id, shape), f = 1 for cells="centre"; nulls dropped."""
    sums: dict[tuple, list[float]] = {}
    for row in table.to_pylist():
        if row["value"] is None:
            continue
        f = row["fraction"] if cells == "fraction" else 1.0
        w = f * math.cos(math.radians(row["latitude"]))
        acc = sums.setdefault((row["message_id"], row["shape"]), [0.0, 0.0])
        acc[0] += row["value"] * w
        acc[1] += w
    return {key: num / den for key, (num, den) in sums.items()}


@pytest.mark.parametrize("cells", ["centre", "fraction"])
def test_area_weighted_mean_polars(cells):
    pl = pytest.importorskip("polars")
    points = GribReader(GRIB).with_shapes(BASIC, label="name", cells=cells).to_table()

    f = pl.col("fraction") if cells == "fraction" else pl.lit(1.0)
    w = f * pl.col("latitude").radians().cos()
    means = (
        pl.from_arrow(points)
        .filter(pl.col("value").is_not_null())
        .group_by("message_id", "shape")
        .agg(((pl.col("value") * w).sum() / w.sum()).alias("mean"))
    )
    got = {
        (m, s): v
        for m, s, v in means.select(
            "message_id", pl.col("shape").cast(pl.Utf8), "mean"
        ).iter_rows()
    }
    want = reference_means(points, cells)
    assert got.keys() == want.keys()
    for key in want:
        assert math.isclose(got[key], want[key], rel_tol=1e-9)


@pytest.mark.parametrize("cells", ["centre", "fraction"])
def test_area_weighted_mean_duckdb(cells):
    duckdb = pytest.importorskip("duckdb")
    points = GribReader(GRIB).with_shapes(BASIC, label="name", cells=cells).to_table()

    f = "fraction" if cells == "fraction" else "1.0"
    w = f"({f} * cos(radians(latitude)))"
    relation = duckdb.sql(
        f"""
        select message_id, shape, sum(value * {w}) / sum({w}) as mean
        from points
        where value is not null
        group by message_id, shape
        order by message_id, shape
        """
    )
    # duckdb 2 renamed fetch_arrow_table (which returned a table; .arrow() now returns a reader)
    means = relation.to_arrow_table() if hasattr(relation, "to_arrow_table") else relation.arrow()
    got = {(r["message_id"], r["shape"]): r["mean"] for r in means.to_pylist()}
    want = reference_means(points, cells)
    assert got.keys() == want.keys()
    for key in want:
        assert math.isclose(got[key], want[key], rel_tol=1e-9)
