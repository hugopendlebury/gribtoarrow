"""Grid cell polygons: ``geometry="polygon"`` / ``"polygon_wkb"`` of to_table / to_parquet and
gribtoarrow.geometry.cell_polygons (issue #15). The cells are the bounds of ``with_shapes(cells="touched")``."""

import json
import math
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from gribtoarrow import GribReader, ZarrReader, geometry

np = pytest.importorskip("numpy")

HERE = Path(__file__).resolve().parent
GLOBAL = str(
    HERE / "ecmwfaifs0h.grib"
)  # regular_ll 0.25 degrees, 1440 x 721, longitudes -180..179.75, poles included
GEP = str(
    HERE / "gep01.t00z.pgrb2a.0p50.f003"
)  # regular_ll 0.5 degrees, 720 x 361, longitudes 0..359.5
LAMBERT = str(
    HERE / "lambert_small.grib2"
)  # 3 messages, 60 x 50; the first two share a grid
LAMBERT_GRID = {"md5Section3": "653e654b6b60e1b9795937462202abac"}
OTHER = str(
    HERE / "other_grids_small.grib2"
)  # polar stereographic, reduced gaussian, rotated lat / lon
STORE = str(HERE / "data" / "zarr" / "stores" / "era5_like_v2.zarr")


def _native(column):
    """(n, 5, 2) vertices of a native geoarrow.polygon column."""
    column = column.combine_chunks() if isinstance(column, pa.ChunkedArray) else column
    rings = column.flatten()
    vertices = rings.flatten()
    assert len(vertices) == 5 * len(column)
    assert rings.offsets.to_pylist()[:3] == [0, 5, 10]
    xy = np.stack(
        [vertices.field("x").to_numpy(), vertices.field("y").to_numpy()], axis=1
    )
    return xy.reshape(len(column), 5, 2)


def _wkb(column):
    column = column.combine_chunks() if isinstance(column, pa.ChunkedArray) else column
    raw = np.frombuffer(column.buffers()[2], dtype=np.uint8)
    records = raw[: 93 * len(column)].reshape(len(column), 93)
    assert (
        records[:, :13]
        == np.frombuffer(
            b"\x01\x03\x00\x00\x00\x01\x00\x00\x00\x05\x00\x00\x00", np.uint8
        )
    ).all()
    coords = np.ascontiguousarray(records[:, 13:]).view("<f8")
    return coords.reshape(len(column), 5, 2)


def _area(rings):
    """Planar shoelace area (degrees squared) of (n, 5, 2) closed rings; positive for counter clockwise."""
    x, y = rings[..., 0], rings[..., 1]
    return 0.5 * (x[:, :-1] * y[:, 1:] - x[:, 1:] * y[:, :-1]).sum(axis=1)


def _sphere_area(rings):
    """Area on the unit sphere of lon / lat rectangles (n, 5, 2): dlon * (sin(lat2) - sin(lat1))."""
    x, y = rings[..., 0], rings[..., 1]
    return np.radians(x.max(axis=1) - x.min(axis=1)) * (
        np.sin(np.radians(y.max(axis=1))) - np.sin(np.radians(y.min(axis=1)))
    )


def _geo(schema):
    return json.loads(schema.metadata[b"geo"])


@pytest.fixture(scope="module")
def global_table():
    return GribReader(GLOBAL).to_table(geometry="polygon")


@pytest.fixture(scope="module")
def lambert_table():
    return GribReader(LAMBERT).where(**LAMBERT_GRID).to_table(geometry="polygon")


# -- the global regular grid ---------------------------------------------------------------------------------------


def test_global_cells_tile_the_sphere(global_table):
    rings = _native(global_table.column("geometry"))
    assert len(rings) == 721 * 1440
    # 0.25 degree cells: a full 360 x 180 degrees of planar area, and the area of the sphere
    assert _area(rings).sum() == pytest.approx(360.0 * 180.0, rel=1e-12)
    assert _sphere_area(rings).sum() == pytest.approx(4 * math.pi, rel=1e-12)


def test_global_cells_are_counter_clockwise_closed_rectangles(global_table):
    rings = _native(global_table.column("geometry"))
    assert (rings[:, 0] == rings[:, 4]).all()
    assert (_area(rings) > 0).all()
    widths = rings[..., 0].max(axis=1) - rings[..., 0].min(axis=1)
    assert widths == pytest.approx(0.25)


def test_global_cells_surround_their_points(global_table):
    rings = _native(global_table.column("geometry"))
    lat = global_table.column("Latitudes").to_numpy()
    lon = global_table.column("Longitudes").to_numpy()
    lon = (lon + 180.0) % 360.0 - 180.0  # the points are wrapped in the geometry
    x, y = rings[..., 0], rings[..., 1]
    assert ((x.min(axis=1) <= lon + 1e-9) & (lon - 1e-9 <= x.max(axis=1))).all()
    assert ((y.min(axis=1) <= lat + 1e-9) & (lat - 1e-9 <= y.max(axis=1))).all()
    # the centre of the cell is the point, except for the half cells of the poles
    interior = np.abs(lat) < 89.9
    assert ((x.min(axis=1) + x.max(axis=1)) / 2)[interior] == pytest.approx(
        lon[interior]
    )
    assert ((y.min(axis=1) + y.max(axis=1)) / 2)[interior] == pytest.approx(
        lat[interior]
    )


def test_global_cells_share_their_edges(global_table):
    rings = _native(global_table.column("geometry")).reshape(721, 1440, 5, 2)
    x, y = rings[..., 0], rings[..., 1]
    xmin, xmax, ymin, ymax = (
        x.min(axis=-1),
        x.max(axis=-1),
        y.min(axis=-1),
        y.max(axis=-1),
    )

    # neighbours in a row: the east edge of a cell is the west edge of the next, modulo a turn (the cell of longitude
    # 180 is moved to -180) and also across the seam where the row wraps round (the last cell to the first)
    def same_longitude(a, b):
        return ((a - b + 180.0) % 360.0 - 180.0) == pytest.approx(0.0, abs=1e-9)

    assert same_longitude(xmax[:, :-1], xmin[:, 1:])
    assert same_longitude(xmax[:, -1], xmin[:, 0])
    # ... and in a column (latitude descends, so the south edge of a row is the north edge of the next)
    assert ymin[:-1, :] == pytest.approx(ymax[1:, :])


def test_poles_are_clamped(global_table):
    y = _native(global_table.column("geometry"))[..., 1]
    assert y.max() == 90.0
    assert y.min() == -90.0


def test_antimeridian_cell_reaches_past_180_instead_of_being_split(global_table):
    rings = _native(global_table.column("geometry"))
    x = rings[..., 0]
    assert x.min() == pytest.approx(-180.125)
    assert x.max() == pytest.approx(
        179.875
    )  # the cell of 180 (moved to -180) is the only one beyond the edge
    assert np.isfinite(x).all()


def test_longitudes_0_360_are_wrapped_with_their_cells():
    table = GribReader(GEP).where(variable="gh", level=10).to_table(geometry="polygon")
    rings = _native(table.column("geometry"))
    x = rings[..., 0]
    assert len(rings) == 361 * 720
    assert _area(rings).sum() == pytest.approx(360.0 * 180.0, rel=1e-12)
    # the points 0 .. 359.5 become -180 .. 179.5, and each cell moves with its centre: the cell of 180 is
    # -180.25 .. -179.75, reaching past the antimeridian instead of being split
    assert x.min() == pytest.approx(-180.25)
    assert x.max() == pytest.approx(179.75)
    assert x.max(axis=1) - x.min(axis=1) == pytest.approx(0.5)
    lon = (table.column("Longitudes").to_numpy() + 180.0) % 360.0 - 180.0
    assert ((x.min(axis=1) < lon) & (lon < x.max(axis=1)))[
        table.column("Latitudes").to_numpy() < 89
    ].all()


def test_wrap_false_keeps_the_grid_longitudes():
    table = GribReader(GEP).where(variable="gh", level=10).to_table()
    cells = geometry.cell_polygons(
        table.column("Latitudes"), table.column("Longitudes"), (361, 720), wrap=False
    )
    x = _native(cells)[..., 0]
    assert x.min() == pytest.approx(-0.25)
    assert x.max() == pytest.approx(359.75)


def test_wkb_equals_native(global_table):
    wkb = GribReader(GLOBAL).to_table(geometry="polygon_wkb")
    assert _wkb(wkb.column("geometry")) == pytest.approx(
        _native(global_table.column("geometry")), abs=0
    )


def test_wkb_is_a_polygon_whatever_the_reader(global_table):
    shapely = pytest.importorskip("shapely")
    wkb = GribReader(GLOBAL).to_table(geometry="polygon_wkb").column("geometry")
    shape = shapely.from_wkb(wkb.slice(721 * 1440 // 2, 3).to_pylist())
    assert [s.geom_type for s in shape] == ["Polygon"] * 3
    assert all(s.is_valid for s in shape)
    assert shapely.area(shape) == pytest.approx(0.25 * 0.25)


# -- a projected (lambert) grid ------------------------------------------------------------------------------------


def test_lambert_cells_are_skewed_counter_clockwise_quadrilaterals(lambert_table):
    rings = _native(lambert_table.column("geometry"))
    assert len(rings) == 6000  # 2 messages
    assert (_area(rings) > 0).all()
    x, y = rings[..., 0], rings[..., 1]
    # not rectangles in longitude / latitude
    assert (x[:, 0] != x[:, 3]).any()
    assert (y[:, 0] != y[:, 1]).any()


def test_lambert_cells_share_their_corners(lambert_table):
    rings = _native(lambert_table.column("geometry"))[:3000].reshape(50, 60, 5, 2)

    def corners(j, i):
        return {tuple(np.round(v, 9)) for v in rings[j, i, :4]}

    for j, i in [(0, 0), (10, 10), (25, 30), (48, 58)]:
        assert len(corners(j, i) & corners(j, i + 1)) == 2  # the shared edge
        assert len(corners(j, i) & corners(j + 1, i)) == 2
        assert len(corners(j, i) & corners(j + 1, i + 1)) == 1  # the shared corner
    # all the corners of the mesh are shared: 61 x 51 distinct corners
    everything = {tuple(np.round(v, 9)) for v in rings[..., :4, :].reshape(-1, 2)}
    assert len(everything) == 61 * 51


def test_the_cells_contain_their_points(lambert_table):
    shapely = pytest.importorskip("shapely")
    polygons = shapely.from_wkb(
        GribReader(LAMBERT)
        .where(**LAMBERT_GRID)
        .to_table(geometry="polygon_wkb")
        .column("geometry")
        .to_pylist()
    )
    lat = lambert_table.column("Latitudes").to_numpy()
    lon = lambert_table.column("Longitudes").to_numpy()
    lon = (lon + 180.0) % 360.0 - 180.0
    assert shapely.contains_xy(polygons, lon, lat).all()


def test_polygons_are_built_once_per_grid():
    reader = GribReader(LAMBERT)
    table = reader.to_table(geometry="polygon")
    assert table.num_rows == 9000  # 3 messages, on 2 grids
    cells = table.column("geometry")
    assert cells.slice(0, 3000).to_pylist() == cells.slice(3000, 3000).to_pylist()
    assert cells.slice(0, 3000).to_pylist() != cells.slice(6000, 3000).to_pylist()
    assert len(reader._cells) == 2


def test_polygons_are_built_once_per_grid_by_concurrent_workers(monkeypatch):
    """map() converts messages on several threads: each grid is still built exactly once, and both stay cached."""
    built = []
    real = geometry.cell_polygons

    def counting(*args, **kwargs):
        built.append(1)
        return real(*args, **kwargs)

    monkeypatch.setattr(geometry, "cell_polygons", counting)
    for _ in range(5):
        built.clear()
        reader = GribReader(LAMBERT)
        reader.to_table(geometry="polygon", max_workers=8)
        assert len(built) == 2
        assert len(reader._cells) == 2


# -- the bounds are those of with_shapes(cells="touched" / "fraction") ---------------------------------------------


def _fractions(path, shape, **where):
    """The ``fraction`` of with_shapes(cells="fraction") by (latitude, longitude)."""
    table = (
        GribReader(path)
        .where(**where)
        .with_shapes(shape, cells="fraction", if_empty="skip")
        .to_table()
    )
    return {
        (round(la, 6), round(lo, 6)): f
        for la, lo, f in zip(
            *(
                table.column(c).to_pylist()
                for c in ("latitude", "longitude", "fraction")
            )
        )
    }


@pytest.mark.parametrize(
    "path, where, ring",
    [
        (GLOBAL, {}, [(2.3, 50.1), (5.6, 50.4), (5.2, 52.9), (2.7, 52.5), (2.3, 50.1)]),
        (
            LAMBERT,
            {"variable": "refc", "step": 0},
            [(-100.0, 36.0), (-97.0, 36.5), (-98.0, 39.0), (-100.0, 36.0)],
        ),
    ],
)
def test_cells_agree_with_the_fractions_of_with_shapes(path, where, ring):
    shapely = pytest.importorskip("shapely")
    shape = shapely.Polygon(ring)
    expected = _fractions(path, shape, **where)
    assert expected, "the shape must touch some cells"
    table = GribReader(path).where(**where).to_table(geometry="polygon_wkb")
    cells = shapely.from_wkb(table.column("geometry").to_pylist())
    fractions = shapely.area(shapely.intersection(cells, shape)) / shapely.area(cells)
    lat, lon = (
        table.column("Latitudes").to_pylist(),
        table.column("Longitudes").to_pylist(),
    )
    computed = {
        (round(la, 6), round(((lo + 180) % 360) - 180, 6)): f
        for la, lo, f in zip(lat, lon, fractions)
        if f > 1e-9
    }
    got = {
        (la, round(((lo + 180) % 360) - 180, 6)): f for (la, lo), f in expected.items()
    }
    assert set(computed) == set(got)
    for key, f in got.items():
        assert computed[key] == pytest.approx(f, abs=1e-5)


# -- metadata, Parquet, errors ---------------------------------------------------------------------------------


def test_geoarrow_fields_and_geoparquet_metadata(global_table):
    field = global_table.schema.field("geometry")
    assert field.metadata[b"ARROW:extension:name"] == b"geoarrow.polygon"
    assert json.loads(field.metadata[b"ARROW:extension:metadata"])["crs"] == "OGC:CRS84"
    assert _geo(global_table.schema) == {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {"geometry": {"encoding": "polygon", "geometry_types": ["Polygon"]}},
    }
    wkb = GribReader(LAMBERT).to_table(geometry="polygon_wkb")
    assert (
        wkb.schema.field("geometry").metadata[b"ARROW:extension:name"]
        == b"geoarrow.wkb"
    )
    assert _geo(wkb.schema) == {
        "version": "1.0.0",
        "primary_column": "geometry",
        "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["Polygon"]}},
    }


@pytest.mark.parametrize("encoding", ["polygon", "polygon_wkb"])
def test_to_parquet_writes_geoparquet_cells(tmp_path, encoding):
    path = tmp_path / "p.parquet"
    GribReader(LAMBERT).where(**LAMBERT_GRID).to_parquet(
        path, single_file=True, geometry=encoding
    )
    assert _geo(pq.read_schema(path))["columns"]["geometry"]["geometry_types"] == [
        "Polygon"
    ]
    table = pq.read_table(path)
    assert table.num_rows == 6000
    rings = (
        _native(table.column("geometry"))
        if encoding == "polygon"
        else _wkb(table.column("geometry"))
    )
    assert (_area(rings) > 0).all()


def test_to_parquet_normalized_puts_the_cells_on_the_grid(tmp_path):
    GribReader(LAMBERT).where(**LAMBERT_GRID).to_parquet(
        tmp_path / "n", layout="normalized", geometry="polygon_wkb"
    )
    grid = pq.read_table(tmp_path / "n" / "grid")
    assert grid.num_rows == 3000
    assert _geo(grid.schema)["columns"]["geometry"]["geometry_types"] == ["Polygon"]
    assert "geometry" not in pq.read_table(tmp_path / "n" / "values").column_names


def test_add_cell_polygons_to_get_data():
    message = next(iter(GribReader(LAMBERT)))
    table = message.get_data()
    result = geometry.add_cell_polygons(table, (50, 60), "polygon_wkb", name="cell")
    assert result.column_names == [*table.column_names, "cell"]
    assert _geo(result.schema)["primary_column"] == "cell"
    assert len(_wkb(result.column("cell"))) == 3000


def test_wrong_shape_and_encoding_are_errors():
    table = next(iter(GribReader(LAMBERT))).get_data()
    with pytest.raises(ValueError, match="does not match"):
        geometry.add_cell_polygons(table, (50, 61))
    with pytest.raises(ValueError, match="at least 2 x 2|structured grid"):
        geometry.add_cell_polygons(table, (3000, 1))
    with pytest.raises(ValueError, match="encoding must be"):
        geometry.add_cell_polygons(table, (50, 60), "wkb")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="'point' or 'wkb'"):
        geometry.add_geometry(table, "polygon")  # type: ignore[arg-type]


def test_reduced_and_unstructured_grids_are_an_error():
    reader = GribReader(OTHER).where(gridType="reduced_gg")
    with pytest.raises(ValueError, match="2-D layout"):
        reader.to_table(geometry="polygon")


def test_polar_stereographic_and_rotated_grids_work():
    table = (
        GribReader(OTHER)
        .where(gridType="polar_stereographic")
        .to_table(geometry="polygon")
    )
    assert (_area(_native(table.column("geometry"))) > 0).all()
    # a cell that holds a geographic pole (the rotated grid has a point on it) is degenerate in longitude / latitude
    table = GribReader(OTHER).where(gridType="rotated_ll").to_table(geometry="polygon")
    rings = _native(table.column("geometry"))
    assert len(rings) == table.num_rows
    assert (_area(rings) > 0).sum() >= len(rings) - 1


def test_polygons_do_not_combine_with_locations_or_shapes():
    cities = pa.table({"lat": [51.5], "lon": [-0.1]})
    with pytest.raises(ValueError, match="whole grids"):
        GribReader(GLOBAL).with_locations(cities).to_table(geometry="polygon")
    with pytest.raises(ValueError, match="whole grids"):
        GribReader(GLOBAL).with_shapes(
            str(HERE / "data" / "shapes" / "basic.geojson")
        ).to_table(geometry="polygon_wkb")


def test_unknown_geometry_names_the_choices():
    with pytest.raises(ValueError, match="polygon_wkb"):
        GribReader(GLOBAL).to_table(geometry="hexagon")  # type: ignore[arg-type]


@pytest.mark.skipif(
    not hasattr(__import__("gribtoarrow")._core, "ZarrArray"),
    reason="built without Zarr support",
)
def test_zarr_readers_only_have_points():
    with pytest.raises(ValueError, match="'point' or 'wkb'"):
        ZarrReader(STORE).to_table(geometry="polygon")  # type: ignore[arg-type]


def test_empty_selection_still_has_the_polygon_column():
    table = GribReader(GLOBAL).where(variable="nothing").to_table(geometry="polygon")
    assert table.num_rows == 0
    assert (
        table.schema.field("geometry").metadata[b"ARROW:extension:name"]
        == b"geoarrow.polygon"
    )
    assert _geo(table.schema)["columns"]["geometry"]["geometry_types"] == ["Polygon"]
