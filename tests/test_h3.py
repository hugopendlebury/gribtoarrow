"""H3 hexagon indexes (issue #20): gribtoarrow.h3, ``h3_resolution=`` of to_table / to_parquet, ``with_h3`` and the CLI
flag. No network: the reference cells are hard coded, and h3-py (a dev dependency only) cross-checks them."""

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

import gribtoarrow
from gribtoarrow import GribReader, ZarrReader, cli, h3

HERE = Path(__file__).resolve().parent
GLOBAL = str(
    HERE / "ecmwfaifs0h.grib"
)  # regular_ll 0.25 degrees, 1440 x 721, longitudes -180..179.75
GEP = str(
    HERE / "gep01.t00z.pgrb2a.0p50.f003"
)  # regular_ll 0.5 degrees, longitudes 0..359.5
MULTI = str(HERE / "multi_version_multi_grids.grib")  # 4 grids, all 0.25 degrees
LAMBERT = str(HERE / "lambert_small.grib2")
OTHER = str(
    HERE / "other_grids_small.grib2"
)  # polar stereographic, reduced gaussian, rotated lat / lon
STORE = str(HERE / "data" / "zarr" / "stores" / "era5_like_v2.zarr")  # a 5 degree grid

# (latitude, longitude, resolution, index): values of the H3 reference implementation (h3-py 4.5, C library 4.x)
REFERENCE = [
    (37.7749, -122.4194, 9, 617700169957507071, "89283082803ffff"),
    (51.5074, -0.1278, 5, 599423697240981503, "85194ad3fffffff"),
    (90.0, 0.0, 5, 599034148002201599, "85032623fffffff"),
    (-90.0, 0.0, 5, 603246196659585023, "85f29383fffffff"),
    (0.0, 180.0, 4, 596704238839529471, "847eb57ffffffff"),
    (0.0, -180.0, 4, 596704238839529471, "847eb57ffffffff"),
    (-33.8688, 151.2093, 6, 606825841984274431, "86be0e35fffffff"),
    (64.1466, -21.9426, 4, 594604747156094975, "84075ddffffffff"),
]
UK = {
    "type": "Polygon",
    "coordinates": [[[-6, 50], [2, 50], [2, 56], [-6, 56], [-6, 50]]],
}


# ---------------------------------------------------------------------------
# cells, strings
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("lat, lon, resolution, index, text", REFERENCE)
def test_cells_match_the_reference_values(lat, lon, resolution, index, text):
    cell = h3.cells([lat], [lon], resolution)
    assert cell.type == pa.uint64()
    assert cell.to_pylist() == [index]
    assert h3.to_string(cell).to_pylist() == [text]
    assert h3.from_string([text]).to_pylist() == [index]


def test_cells_match_h3_py_on_many_points():
    h3py = pytest.importorskip("h3")
    n = 2000
    lat = [-89.9 + 179.8 * ((i * 7919) % n) / n for i in range(n)]
    lon = [-359.9 + 719.8 * ((i * 104729) % n) / n for i in range(n)]
    for resolution in (0, 3, 5, 9, 15):
        got = h3.cells(lat, lon, resolution).to_pylist()
        want = [
            int(h3py.latlng_to_cell(a, ((b + 180.0) % 360.0) - 180.0, resolution), 16)
            for a, b in zip(lat, lon)
        ]
        assert got == want


def test_nulls_nan_and_infinity_give_null_cells():
    lat = pa.array([51.5, None, float("nan"), 51.5, 51.5])
    lon = pa.array([0.0, 0.0, 0.0, None, float("inf")])
    cells = h3.cells(lat, lon, 5)
    assert cells.null_count == 4
    assert cells[0].is_valid


def test_longitudes_are_wrapped_by_normalise_lonlat():
    lat = [51.5074] * 4
    cells = h3.cells(lat, [-0.1278, 359.8722, -360.1278, 719.8722], 5).to_pylist()
    assert len(set(cells)) == 1
    assert (
        h3.cells([0.0], [180.0], 4).to_pylist()
        == h3.cells([0.0], [-180.0], 4).to_pylist()
    )
    assert (
        h3.cells([10.0], [190.0], 4).to_pylist()
        == h3.cells([10.0], [-170.0], 4).to_pylist()
    )


def test_poles_and_pentagons():
    north = h3.cells([90.0], [0.0], 3)
    south = h3.cells([-90.0], [123.0], 3)
    assert north.null_count == south.null_count == 0
    # H3 pentagons: 12 per resolution, indexes ending in the digits of base cells 4, 14, ...; 8009fffffffffff is one
    pentagon = h3.from_string(["8009fffffffffff"])
    assert pentagon.null_count == 0
    centre = pa.table(gribtoarrow._core.h3_cell_to_latlng(pentagon)).to_pylist()[0]
    assert (
        h3.cells([centre["latitude"]], [centre["longitude"]], 0).to_pylist()
        == pentagon.to_pylist()
    )


def test_invalid_latitude_policies():
    with pytest.raises(ValueError, match="outside"):
        h3.cells([91.0], [0.0], 5)
    assert h3.cells([91.0], [0.0], 5, invalid_lat="null").null_count == 1
    clamped = h3.cells([91.0], [0.0], 5, invalid_lat="clamp").to_pylist()
    assert clamped == h3.cells([90.0], [0.0], 5).to_pylist()


@pytest.mark.parametrize("resolution", [-1, 16, 99])
def test_resolution_range(resolution):
    with pytest.raises(ValueError, match="between 0 and 15"):
        h3.cells([1.0], [1.0], resolution)


@pytest.mark.parametrize("resolution", [True, 4.5, "4", None])
def test_resolution_type(resolution):
    with pytest.raises(TypeError, match="integer"):
        h3.cells([1.0], [1.0], resolution)


def test_empty_input_and_chunked_input():
    assert len(h3.cells([], [], 4)) == 0
    lat = pa.chunked_array([[51.5], [51.6]])
    lon = pa.chunked_array([[0.0, 0.1]])
    assert len(h3.cells(lat, lon, 4)) == 2


def test_to_string_keeps_nulls_and_round_trips():
    cells = h3.cells(pa.array([51.5, None, -33.9]), pa.array([0.0, 1.0, 151.2]), 7)
    text = h3.to_string(cells)
    assert text.null_count == 1 and text.type == pa.string()
    assert all(len(s) == 15 for s in text.drop_null().to_pylist())
    assert h3.from_string(text).to_pylist() == cells.to_pylist()
    assert h3.from_string(["not a cell", None, ""]).null_count == 3


def test_to_string_of_a_slice():
    cells = h3.cells([10.0, 20.0, 30.0], [10.0, 20.0, 30.0], 3)
    assert (
        h3.to_string(cells.slice(1)).to_pylist() == h3.to_string(cells).to_pylist()[1:]
    )


def test_hex_areas_match_the_plan():
    assert round(h3.hex_area_km2(3)) == 12393
    assert round(h3.hex_area_km2(4)) == 1770
    assert round(h3.hex_area_km2(5)) == 253
    assert round(h3.hex_area_km2(6)) == 36


# ---------------------------------------------------------------------------
# add_h3
# ---------------------------------------------------------------------------


def test_add_h3_finds_the_coordinates_of_both_naming_schemes():
    for names, lat, lon in (
        ("legacy", "Latitudes", "Longitudes"),
        ("v1", "latitude", "longitude"),
    ):
        table = GribReader(GLOBAL).to_table(names=names)
        out = h3.add_h3(table.slice(0, 1000), 4)
        assert (
            out.column_names[-1] == "h3" and out.schema.field("h3").type == pa.uint64()
        )
        want = h3.cells(table[lat].slice(0, 1000), table[lon].slice(0, 1000), 4)
        assert out["h3"].combine_chunks().to_pylist() == want.to_pylist()


def test_add_h3_errors_and_options():
    table = pa.table({"a": [51.5], "b": [0.0], "h3": [1]})
    with pytest.raises(ValueError, match="no coordinate columns"):
        h3.add_h3(table, 4)
    with pytest.raises(ValueError, match="already has a column"):
        h3.add_h3(table, 4, latitude="a", longitude="b")
    with pytest.raises(ValueError, match="both latitude"):
        h3.add_h3(table, 4, latitude="a")
    out = h3.add_h3(table, 4, latitude="a", longitude="b", name="cell")
    assert out.column_names == ["a", "b", "h3", "cell"]


# ---------------------------------------------------------------------------
# suggest_h3_resolution
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spacing, method, expected",
    [
        (0.25, "bin", 4),
        (0.25, "sample", 5),
        (0.5, "bin", 3),
        (0.5, "sample", 4),
        (0.1, "bin", 5),
        (1.0, "bin", 2),
    ],
)
def test_suggest_resolution_from_a_spacing(spacing, method, expected):
    assert h3.suggest_h3_resolution(spacing, method=method) == expected


def test_suggest_resolution_follows_the_latitude():
    assert h3.suggest_h3_resolution(0.25, latitude=52.0) == 4
    assert h3.suggest_h3_resolution(0.25, latitude=52.0, method="sample") == 5
    # near the equator the 0.25 degree cell is larger: the sampling hexagon must not be
    assert h3.suggest_h3_resolution(0.25, latitude=0.0, method="sample") == 5
    assert h3.suggest_h3_resolution(0.25, latitude=80.0, method="sample") == 6


def test_suggest_resolution_from_messages():
    assert h3.suggest_h3_resolution(next(iter(GribReader(GLOBAL)))) == 4
    assert (
        h3.suggest_h3_resolution(next(iter(GribReader(GLOBAL))), method="sample") == 5
    )
    assert h3.suggest_h3_resolution(next(iter(GribReader(GEP)))) == 3
    assert h3.suggest_h3_resolution(next(iter(GribReader(GEP))), method="sample") == 4
    message = next(iter(GribReader(GLOBAL)))
    area = h3.grid_cell_area_km2(*message._h3_grid())
    assert area == pytest.approx(4 * 3.14159265 * 6371.0088**2 / 1038240, rel=0.01)


def test_suggest_resolution_for_a_zarr_field():
    field = next(iter(ZarrReader(STORE)))
    assert (
        h3.suggest_h3_resolution(field) == 0
    )  # a 5 degree grid: 308,000 km2 at the equator


def test_suggest_resolution_uses_the_largest_cell_and_dx_dy():
    message = next(iter(GribReader(GLOBAL)))
    # the cell at the equator: 0.25 x 0.25 degrees = about 772 km2
    assert message._h3_area_km2() == pytest.approx(772.0, rel=0.01)
    lambert = next(iter(GribReader(LAMBERT)))  # DxInMetres = DyInMetres = 50000
    assert lambert._h3_area_km2() == pytest.approx(2500.0)
    assert h3.suggest_h3_resolution(lambert) == 3
    assert h3.suggest_h3_resolution(lambert, method="sample") == 4


def test_suggest_resolution_for_unreadable_grids_says_to_pass_an_int():
    for message in GribReader(OTHER):
        kind = message.get_string_parameter_or_default("gridType", "")
        if kind in ("reduced_gg", "rotated_ll"):
            with pytest.raises(ValueError, match="pass an integer"):
                h3.suggest_h3_resolution(message)
    with pytest.raises(ValueError, match="pass an integer"):
        GribReader(OTHER).to_table(h3_resolution="auto")


def test_suggest_resolution_errors():
    with pytest.raises(ValueError, match="method"):
        h3.suggest_h3_resolution(0.25, method="nope")
    with pytest.raises(ValueError, match="positive"):
        h3.suggest_h3_resolution(0.0)
    with pytest.raises(TypeError, match="spacing"):
        h3.suggest_h3_resolution("0.25")
    with pytest.raises(ValueError, match="latitude"):
        h3.suggest_h3_resolution(next(iter(GribReader(GLOBAL))), latitude=10.0)


# ---------------------------------------------------------------------------
# cells_in_shapes
# ---------------------------------------------------------------------------


def test_cells_in_shapes_matches_h3_py():
    h3py = pytest.importorskip("h3")
    out = h3.cells_in_shapes({"uk": UK}, 4)
    assert out.schema.names == ["shape_id", "shape", "h3"]
    assert out.schema.field("shape_id").type == pa.uint32()
    assert set(out["shape"].to_pylist()) == {"uk"}
    poly = h3py.LatLngPoly([(50, -6), (50, 2), (56, 2), (56, -6)])
    want = sorted(int(c, 16) for c in h3py.geo_to_cells(poly, 4))
    assert out["h3"].to_pylist() == want


def test_cells_in_shapes_holes_multipolygons_and_containment():
    h3py = pytest.importorskip("h3")
    holed = {
        "type": "Polygon",
        "coordinates": [
            [[-6, 50], [2, 50], [2, 56], [-6, 56], [-6, 50]],
            [[-3, 52], [-1, 52], [-1, 54], [-3, 54], [-3, 52]],
        ],
    }
    full = h3.cells_in_shapes(UK, 4)
    holes = h3.cells_in_shapes(holed, 4)
    assert 0 < holes.num_rows < full.num_rows
    poly = h3py.LatLngPoly(
        [(50, -6), (50, 2), (56, 2), (56, -6)], [(52, -3), (52, -1), (54, -1), (54, -3)]
    )
    assert holes["h3"].to_pylist() == sorted(
        int(c, 16) for c in h3py.geo_to_cells(poly, 4)
    )

    multi = {
        "type": "MultiPolygon",
        "coordinates": [
            [[[-6, 50], [-2, 50], [-2, 56], [-6, 56], [-6, 50]]],
            [[[-4, 50], [2, 50], [2, 56], [-4, 56], [-4, 50]]],  # overlaps the first
        ],
    }
    cells = h3.cells_in_shapes(multi, 4)["h3"].to_pylist()
    assert cells == sorted(set(cells))  # every cell once, sorted
    assert set(cells) == set(full["h3"].to_pylist())

    centre = h3.cells_in_shapes(UK, 4, containment="centre").num_rows
    inside = h3.cells_in_shapes(UK, 4, containment="full").num_rows
    overlap = h3.cells_in_shapes(UK, 4, containment="overlapping").num_rows
    assert inside < centre < overlap
    with pytest.raises(ValueError, match="containment"):
        h3.cells_in_shapes(UK, 4, containment="touching")


def test_cells_in_shapes_labels_and_several_shapes():
    west = {
        "type": "Polygon",
        "coordinates": [[[-6, 50], [-2, 50], [-2, 56], [-6, 56], [-6, 50]]],
    }
    east = {
        "type": "Polygon",
        "coordinates": [[[-2, 50], [2, 50], [2, 56], [-2, 56], [-2, 50]]],
    }
    out = h3.cells_in_shapes({"west": west, "east": east}, 4)
    assert set(out["shape"].to_pylist()) == {"west", "east"}
    west_cells = set(out.filter(pc.equal(out["shape"], "west"))["h3"].to_pylist())
    east_cells = set(out.filter(pc.equal(out["shape"], "east"))["h3"].to_pylist())
    assert (
        west_cells and east_cells and not west_cells & east_cells
    )  # tiling shapes share no centre


def test_cells_in_shapes_across_the_antimeridian():
    fiji = {
        "type": "Polygon",
        "coordinates": [[[176, -20], [-176, -20], [-176, -16], [176, -16], [176, -20]]],
    }
    out = h3.cells_in_shapes(fiji, 4)
    assert out.num_rows > 20
    centres = pa.table(gribtoarrow._core.h3_cell_to_latlng(out["h3"].combine_chunks()))
    lon = centres["longitude"].to_pylist()
    assert min(lon) < -176 + 1 and max(lon) > 176 - 1  # both sides of the line
    assert all(abs(x) > 175 for x in lon)


def test_cells_in_shapes_of_a_tiny_shape_is_empty():
    tiny = {
        "type": "Polygon",
        "coordinates": [[[0, 0], [0.001, 0], [0.001, 0.001], [0, 0.001], [0, 0]]],
    }
    assert h3.cells_in_shapes(tiny, 3).num_rows == 0


# ---------------------------------------------------------------------------
# h3_resolution of the readers
# ---------------------------------------------------------------------------


def test_to_table_h3_resolution_grib():
    table = GribReader(GLOBAL).to_table(h3_resolution=4)
    assert table.column_names[-1] == "h3"
    assert table.schema.field("h3").type == pa.uint64()
    assert table["h3"].null_count == 0
    want = h3.cells(table["Latitudes"], table["Longitudes"], 4)
    assert table["h3"].combine_chunks().to_pylist() == want.to_pylist()
    plain = GribReader(GLOBAL).to_table()
    assert table.drop_columns(["h3"]).equals(plain)
    # about 3.7 grid points a hexagon: grouping is the point of the column
    cells = pc.unique(table["h3"])
    assert 1038240 / len(cells) == pytest.approx(3.7, abs=0.5)


def test_h3_uses_normalised_longitudes_of_0_360_grids():
    table = GribReader(GEP).to_table(h3_resolution=3, longitudes="file")
    assert pc.max(table["Longitudes"]).as_py() > 300
    want = h3.cells(table["Latitudes"], table["Longitudes"], 3)
    assert table["h3"].combine_chunks().to_pylist() == want.to_pylist()
    default = GribReader(GEP).to_table(h3_resolution=3)
    assert default["h3"].equals(table["h3"])


def test_h3_matches_h3_py_for_the_grid_points():
    h3py = pytest.importorskip("h3")
    table = GribReader(GEP).to_table(h3_resolution=3).slice(0, 3000)
    lat, lon, got = (table[c].to_pylist() for c in ("Latitudes", "Longitudes", "h3"))
    assert got == [int(h3py.latlng_to_cell(a, b, 3), 16) for a, b in zip(lat, lon)]


def test_h3_resolution_with_geometry_and_names():
    table = GribReader(GLOBAL).to_table(geometry="point", h3_resolution=4, names="v1")
    assert table.column_names[-2:] == ["geometry", "h3"]
    want = h3.cells(table["latitude"], table["longitude"], 4)
    assert table["h3"].combine_chunks().to_pylist() == want.to_pylist()


def test_h3_resolution_of_locations_is_the_cell_of_the_location():
    locations = pa.table(
        {"name": ["London", "Sydney"], "lat": [51.51, -33.87], "lon": [-0.13, 151.21]}
    )
    table = GribReader(GLOBAL).with_locations(locations).to_table(h3_resolution=5)
    assert table["name"].to_pylist() == ["London", "Sydney"]
    assert (
        table["h3"].to_pylist()
        == h3.cells([51.51, -33.87], [-0.13, 151.21], 5).to_pylist()
    )
    grid = (
        GribReader(GLOBAL)
        .with_locations(locations)
        .to_table(h3_resolution=5, geometry_point="grid")
    )
    assert grid["h3"].to_pylist() == table["h3"].to_pylist()  # always the location


def test_h3_resolution_of_shapes_is_the_grid_point():
    table = (
        GribReader(GLOBAL).with_shapes({"uk": UK}).to_table(h3_resolution=5, names="v1")
    )
    assert table.num_rows > 0
    want = h3.cells(table["latitude"], table["longitude"], 5)
    assert table["h3"].combine_chunks().to_pylist() == want.to_pylist()


def test_h3_resolution_of_an_empty_result():
    reader = GribReader(GLOBAL).where(variable="nothing like this")
    table = reader.to_table(h3_resolution=4)
    assert table.num_rows == 0
    assert table.schema.field("h3").type == pa.uint64()
    auto = (
        GribReader(GLOBAL)
        .where(variable="nothing like this")
        .to_table(h3_resolution="auto")
    )
    assert auto.schema.field("h3").type == pa.uint64()


def test_auto_resolution_per_grid():
    table = GribReader(MULTI).to_table(h3_resolution="auto")
    assert table["h3"].null_count == 0
    # every message of this file is on a 0.25 degree grid: one resolution, 4
    first = pc.unique(table["h3"]).to_pylist()[:50]
    assert {(c >> 52) & 0xF for c in first} == {4}


def test_auto_resolution_gives_mixed_resolutions_for_mixed_grids(tmp_path):
    # GRIB is a concatenable format: a 0.25 and a 0.5 degree global grid in one file
    path = tmp_path / "mixed.grib"
    path.write_bytes(Path(GLOBAL).read_bytes() + Path(GEP).read_bytes())
    table = GribReader(str(path)).to_table(h3_resolution="auto")
    resolution = pc.bit_wise_and(pc.shift_right(table["h3"], 52), 15)
    counts = {
        r.as_py(): c.as_py() for r, c in zip(*pc.value_counts(resolution).flatten())
    }
    assert set(counts) == {3, 4}
    # equality only ever matches cells of one resolution: the coarse cell is the parent of a fine one
    fine = table.filter(pc.equal(resolution, 4))["h3"].combine_chunks()
    coarse = table.filter(pc.equal(resolution, 3))["h3"].combine_chunks()
    assert not set(fine.to_pylist()) & set(coarse.to_pylist())


def test_h3_resolution_zarr():
    reader = ZarrReader(STORE)
    table = reader.to_table(h3_resolution=2)
    assert table["h3"].null_count == 0
    want = h3.cells(table["Latitudes"], table["Longitudes"], 2)
    assert table["h3"].combine_chunks().to_pylist() == want.to_pylist()
    auto = ZarrReader(STORE).to_table(h3_resolution="auto")
    assert {(c >> 52) & 0xF for c in pc.unique(auto["h3"]).to_pylist()} == {0}


def test_h3_resolution_zarr_locations():
    locations = pa.table({"lat": [51.5, -20.0], "lon": [0.0, 300.0]})
    table = ZarrReader(STORE).with_locations(locations).to_table(h3_resolution=4)
    assert (
        table["h3"].to_pylist()[:2]
        == h3.cells([51.5, -20.0], [0.0, 300.0], 4).to_pylist()
    )


@pytest.mark.parametrize("bad", [16, -1, "fine", 2.5, True])
def test_h3_resolution_is_validated(bad):
    with pytest.raises((ValueError, TypeError)):
        GribReader(GLOBAL).to_table(h3_resolution=bad)
    with pytest.raises((ValueError, TypeError)):
        GribReader(GLOBAL).to_parquet("unused", h3_resolution=bad)


def test_to_parquet_long_and_single_file(tmp_path):
    result = GribReader(GLOBAL).to_parquet(
        tmp_path / "long", h3_resolution=4, max_workers=2
    )
    table = pq.read_table(result.path).sort_by("message_id")
    assert table.schema.field("h3").type == pa.uint64()
    assert (
        table["h3"].to_pylist()
        == GribReader(GLOBAL).to_table(h3_resolution=4)["h3"].to_pylist()
    )
    single = tmp_path / "single.parquet"
    GribReader(GLOBAL).to_parquet(
        single, single_file=True, h3_resolution="auto", geometry="point"
    )
    got = pq.read_table(single)
    assert got.column_names[-2:] == ["geometry", "h3"]
    assert got["h3"].to_pylist() == table["h3"].to_pylist()


def test_to_parquet_normalized_layout_puts_h3_in_the_grid_table(tmp_path):
    GribReader(GLOBAL).to_parquet(tmp_path / "n", layout="normalized", h3_resolution=4)
    grid = pq.read_table(tmp_path / "n" / "grid")
    values = pq.read_table(tmp_path / "n" / "values")
    assert "h3" in grid.column_names and "h3" not in values.column_names
    assert (
        grid["h3"].to_pylist()
        == h3.cells(grid["Latitudes"], grid["Longitudes"], 4).to_pylist()
    )


def test_to_parquet_of_an_empty_selection_has_the_column(tmp_path):
    reader = GribReader(GLOBAL).where(variable="nothing like this")
    reader.to_parquet(tmp_path / "e.parquet", single_file=True, h3_resolution=4)
    assert pq.read_table(tmp_path / "e.parquet").schema.field("h3").type == pa.uint64()


# ---------------------------------------------------------------------------
# with_h3
# ---------------------------------------------------------------------------


def test_with_h3_shapes_samples_at_the_centres():
    cells = h3.cells_in_shapes({"uk": UK}, 4)
    table = GribReader(GLOBAL).with_h3({"uk": UK}, 4).to_table()
    assert table.num_rows == cells.num_rows
    assert table["h3"].to_pylist() == cells["h3"].to_pylist()
    assert set(table["shape"].to_pylist()) == {"uk"}
    centres = pa.table(
        gribtoarrow._core.h3_cell_to_latlng(cells["h3"].combine_chunks())
    )
    assert table["lat"].to_pylist() == centres["latitude"].to_pylist()
    assert table["lon"].to_pylist() == centres["longitude"].to_pylist()
    # the value is the one of the nearest grid point, which is at most half a diagonal of the 0.25 degree cell away
    assert pc.max(table["distance"]).as_py() < 20.0
    direct = (
        GribReader(GLOBAL)
        .with_locations(
            pa.table({"lat": centres["latitude"], "lon": centres["longitude"]})
        )
        .to_table()
    )
    assert table["value"].to_pylist() == direct["value"].to_pylist()


def test_with_h3_cells_in_any_form():
    cells = h3.cells([51.5, 52.0, 53.0], [-1.0, 0.0, 1.0], 5)
    expected = GribReader(GLOBAL).with_h3(cells).to_table()
    assert expected["h3"].to_pylist() == cells.to_pylist()
    for source in (
        cells.to_pylist(),
        h3.to_string(cells),
        h3.to_string(cells).to_pylist(),
        pa.table({"h3": cells, "name": ["a", "b", "c"]}),
        pa.chunked_array([cells]),
    ):
        got = GribReader(GLOBAL).with_h3(source).to_table()
        assert got["h3"].to_pylist() == cells.to_pylist()
        assert got["value"].to_pylist() == expected["value"].to_pylist()
    named = (
        GribReader(GLOBAL)
        .with_h3(pa.table({"h3": cells, "name": ["a", "b", "c"]}))
        .to_table()
    )
    assert named["name"].to_pylist() == ["a", "b", "c"]


def test_with_h3_joins_datasets_cell_to_cell():
    cells = h3.cells_in_shapes({"uk": UK}, 4)
    a = GribReader(GLOBAL).with_h3(cells).to_table()
    b = (
        GribReader(GEP).with_h3(cells).to_table()
    )  # a 0.5 degree grid with 0..360 longitudes
    assert (
        set(a["h3"].to_pylist())
        == set(b["h3"].to_pylist())
        == set(cells["h3"].to_pylist())
    )
    assert b.num_rows % cells.num_rows == 0
    assert pc.max(b["distance"]).as_py() < 40.0


def test_with_h3_bilinear_uses_four_neighbours():
    cells = h3.cells([51.5], [-1.0], 5)
    near = GribReader(GLOBAL).with_h3(cells).to_table()
    four = GribReader(GLOBAL).with_h3(cells, method="bilinear").to_table()
    assert near.num_rows == four.num_rows == 1
    assert four["value"][0].as_py() == pytest.approx(near["value"][0].as_py(), abs=3.0)
    assert four["value"][0].as_py() != near["value"][0].as_py()


def test_with_h3_in_the_antimeridian_and_polar_regions():
    cells = h3.cells([0.0, 70.0, 89.9, -89.9], [179.99, -179.99, 10.0, 10.0], 4)
    table = GribReader(GLOBAL).with_h3(cells).to_table()
    assert table.num_rows == 4 and table["value"].null_count == 0


def test_with_h3_errors():
    reader = GribReader(GLOBAL)
    with pytest.raises(ValueError, match="resolution"):
        reader.with_h3({"uk": UK})
    with pytest.raises(ValueError, match="applies to shapes"):
        reader.with_h3(h3.cells([51.0], [0.0], 4), 4)
    with pytest.raises(ValueError, match="method"):
        reader.with_h3(h3.cells([51.0], [0.0], 4), method="cubic")
    with pytest.raises(ValueError, match="not valid"):
        reader.with_h3(pa.array([12345], pa.uint64()))
    with pytest.raises(TypeError, match="uint64"):
        reader.with_h3(pa.array([1.5]))
    with pytest.raises(ValueError, match="lat"):
        reader.with_h3(pa.table({"h3": h3.cells([51.0], [0.0], 4), "lat": [1.0]}))
    shaped = GribReader(GLOBAL).with_shapes({"uk": UK})
    with pytest.raises(ValueError):
        shaped.with_h3(h3.cells([51.0], [0.0], 4))
    # the h3 column of with_h3 is already there
    with pytest.raises(ValueError, match="already has a column"):
        GribReader(GLOBAL).with_h3(h3.cells([51.0], [0.0], 4)).to_table(h3_resolution=4)


def test_with_h3_drops_null_cells():
    cells = pa.array([h3.cells([51.0], [0.0], 4)[0].as_py(), None], pa.uint64())
    table = GribReader(GLOBAL).with_h3(cells).to_table()
    assert table.num_rows == 1


def test_with_h3_zarr():
    cells = h3.cells([51.5, -20.0], [0.0, -60.0], 3)
    table = ZarrReader(STORE).with_h3(cells).to_table()
    assert table["h3"].to_pylist()[:2] == cells.to_pylist()
    assert table["value"].null_count < table.num_rows


# ---------------------------------------------------------------------------
# the CLI
# ---------------------------------------------------------------------------


def test_cli_convert_h3_resolution(tmp_path):
    out = tmp_path / "t.parquet"
    assert cli.main(["convert", GLOBAL, "--h3-resolution", "4", "-o", str(out)]) == 0
    table = pq.read_table(out)
    assert table.schema.field("h3").type == pa.uint64()
    want = h3.cells(table["Latitudes"], table["Longitudes"], 4)
    assert table["h3"].to_pylist() == want.to_pylist()


def test_cli_convert_h3_resolution_auto_csv(capsys):
    assert cli.main(["convert", GEP, "--h3-resolution", "auto", "--limit", "3"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert "h3" in lines[0].replace('"', "").split(",")
    assert len(lines) == 4


def test_cli_rejects_a_bad_h3_resolution(capsys):
    with pytest.raises(SystemExit):
        cli.main(["convert", GLOBAL, "--h3-resolution", "16"])
    assert "0 to 15" in capsys.readouterr().err


def test_cli_json_has_integer_cells(capsys):
    cli.main(
        ["convert", GLOBAL, "--h3-resolution", "3", "--limit", "2", "--format", "jsonl"]
    )
    row = json.loads(capsys.readouterr().out.splitlines()[0])
    assert isinstance(row["h3"], int)


def test_auto_resolution_differs_between_the_grids_of_one_file():
    path = str(
        HERE / "lambert_mixed_regular.grib"
    )  # Lambert 50 km and regular 0.25 degree grids
    table = GribReader(path).to_table(h3_resolution="auto", names="v1")
    resolution = pc.bit_wise_and(pc.shift_right(table["h3"], 52), 15)
    by_grid = {}
    for message in GribReader(path):
        by_grid.setdefault(message.grid_id, h3.suggest_h3_resolution(message))
    assert set(by_grid.values()) == {3, 4}
    assert set(pc.unique(resolution).to_pylist()) == {3, 4}
    # each message's rows carry the resolution of its own grid
    ids = table["message_id"].to_pylist()
    seen = {}
    for i, r in zip(
        ids[:: max(1, len(ids) // 5000)],
        resolution.to_pylist()[:: max(1, len(ids) // 5000)],
    ):
        seen.setdefault(i, set()).add(r)
    assert all(len(v) == 1 for v in seen.values())
