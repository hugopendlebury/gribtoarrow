"""Conservative (area-weighted) remapping of grid cells to H3 hexagons (#44): the full suite.

The quick checks are in test_h3_conservative_smoke.py. Here: completeness of the overlap weights, constant fields,
conservation, the antimeridian, the poles, the pentagons, missing values, agreement with point binning, the weights
cache, the API errors, the output shape, the CLI and the projected / Zarr grids. Known defects are kept as strict
xfails with their numbers in the reason.
"""

import math
from functools import cache
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from gribtoarrow import GribReader, ZarrReader, cli, h3

np = pytest.importorskip("numpy")  # the wheel builds test without numpy: test_h3_conservative_smoke covers them

HERE = Path(__file__).resolve().parent
GLOBAL = str(HERE / "ecmwfaifs0h.grib")  # regular_ll 0.25 degrees, -180..179.75
GEP = str(HERE / "gep01.t00z.pgrb2a.0p50.f003")  # regular_ll 0.5 degrees, 0..359.5, 85 messages on one grid
NORWAY = str(HERE / "norway.grb")  # regular_ll 0.05 degrees, 49 x 21 points, regional
LAMBERT = str(HERE / "lambert_small.grib2")  # projected (lambert), regional
MISSING = str(HERE / "missing_values.grib")
NO_BITMAP_MISSING = str(HERE / "no_bitmap_missing_value.grib2")
OTHER = str(HERE / "other_grids_small.grib2")  # polar stereographic, reduced Gaussian, rotated lat / lon
EAST = str(HERE / "antimeridian_east_edge_180.grb")
WEST = str(HERE / "antimeridian_west_edge_minus180.grb")
STORE = str(HERE / "data" / "zarr" / "stores" / "era5_like_v2.zarr")  # 5 degree grid

R_KM = 6371.0088  # the radius the conservative remapping uses
EARTH_KM2 = 4 * math.pi * R_KM**2
CONSTANT = 3.25
COVERAGE_TOL = 1e-5  # coverage is not clamped to 1: it is within about 3e-7 of it on the global grids


# ---------------------------------------------------------------------------
# helpers (loaded once per process: the weights of a 0.25 degree grid are a few seconds to build)
# ---------------------------------------------------------------------------


@cache
def _field(path):
    """The first field of a GRIB file, or of a Zarr store."""
    if path == STORE:
        return next(iter(ZarrReader(path)))
    return next(iter(GribReader(path)))


@cache
def _weights_table(path, resolution):
    return h3.conservative_weights(_field(path), resolution)


@cache
def _weights(path, resolution):
    return h3._weights_of(_field(path), resolution)


@cache
def _remap(path, resolution):
    return h3.remap_conservative(_field(path), resolution)


@cache
def _points(path):
    """Legacy names, longitudes as the file stores them: Latitudes, Longitudes, Values (one row per grid point)."""
    return _field(path).get_data(names="legacy", longitudes="file")


def _constant(path, resolution, value=CONSTANT):
    weights = _weights(path, resolution)
    return pa.table(weights.apply(pa.array(np.full(weights.num_points, value, dtype=np.float64))))


def _cell_areas(lat, dlat, dlon):
    """Exact area (km²) of the lat / lon cells of a regular grid, centred on ``lat`` with the spacing given."""
    lo = np.radians(np.clip(np.asarray(lat, dtype=float) - dlat / 2, -90, 90))
    hi = np.radians(np.clip(np.asarray(lat, dtype=float) + dlat / 2, -90, 90))
    return R_KM**2 * np.radians(dlon) * (np.sin(hi) - np.sin(lo))


def _overlap_per_point(path, resolution):
    """Σ overlap_km2 of every grid point (the area its weights cover)."""
    w = _weights_table(path, resolution)
    n = _points(path).num_rows
    return np.bincount(
        w["point_index"].to_numpy(), weights=w["overlap_km2"].to_numpy(), minlength=n
    )


def _by_hexagon(table):
    """h3 -> (value, coverage) of a table of hexagons."""
    return dict(zip(table["h3"].to_pylist(), zip(table["value"].to_pylist(), table["coverage"].to_pylist())))


def _assert_full(by_hex, cells):
    """Each cell is a hexagon of the output, with coverage 1 (within COVERAGE_TOL) and the constant value."""
    for cell in cells:
        assert cell in by_hex, f"hexagon {cell} is missing from the output"
        value, coverage = by_hex[cell]
        assert coverage == pytest.approx(1.0, abs=COVERAGE_TOL), f"hexagon {cell}"
        assert value == pytest.approx(CONSTANT, rel=1e-12), f"hexagon {cell}"


# ---------------------------------------------------------------------------
# 1. the weights are complete
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("resolution", [1, 2])
def test_global_weights_sum_to_the_sphere(resolution):
    total = sum(_weights_table(GLOBAL, resolution)["overlap_km2"].to_pylist())
    assert total == pytest.approx(EARTH_KM2, rel=1e-6)


def test_global_weights_sum_to_the_sphere_at_half_a_degree():
    total = sum(_weights_table(GEP, 2)["overlap_km2"].to_pylist())
    assert total == pytest.approx(EARTH_KM2, rel=1e-6)


def test_hexagon_areas_sum_to_the_sphere():
    cells = _weights_table(GLOBAL, 2)["h3"].unique()
    assert sum(h3.cell_area_km2(cells).to_pylist()) == pytest.approx(EARTH_KM2, rel=1e-9)


def test_each_cell_is_covered_by_its_whole_area_at_resolution_3():
    # the global grid at a fine resolution: every grid cell's overlaps add up to the exact cell area
    lat = _points(GLOBAL)["Latitudes"].to_numpy()
    expected = _cell_areas(lat, 0.25, 0.25)
    got = _overlap_per_point(GLOBAL, 3)
    assert np.max(np.abs(got / expected - 1)) < 1e-6


def test_each_cell_is_covered_by_its_whole_area_on_a_regional_grid():
    lat = _points(NORWAY)["Latitudes"].to_numpy()
    expected = _cell_areas(lat, 0.05, 0.05)
    got = _overlap_per_point(NORWAY, 3)
    assert np.max(np.abs(got / expected - 1)) < 1e-6


def test_each_cell_is_covered_by_its_whole_area_at_resolution_2():
    lat = _points(GEP)["Latitudes"].to_numpy()
    expected = _cell_areas(lat, 0.5, 0.5)
    got = _overlap_per_point(GEP, 2)
    assert np.max(np.abs(got / expected - 1)) < 1e-6


def test_coarsest_resolution_is_complete():
    total = sum(_weights_table(GLOBAL, 0)["overlap_km2"].to_pylist())
    assert total == pytest.approx(EARTH_KM2, rel=1e-6)
    pentagons = set(h3.pentagons(0).to_pylist())
    by_hex = _by_hexagon(_remap(GLOBAL, 0))
    for cell in pentagons:
        assert by_hex[cell][1] == pytest.approx(1.0, abs=COVERAGE_TOL)


# ---------------------------------------------------------------------------
# 2. a constant field gives the constant, coverage 1 on a global grid
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("path", "resolution"), [(GLOBAL, 2), (GEP, 2), (NORWAY, 3)])
def test_constant_field_gives_the_constant_everywhere(path, resolution):
    out = _constant(path, resolution)
    values = out["value"].to_pylist()
    assert None not in values
    assert values == pytest.approx([CONSTANT] * len(values), rel=1e-12)


@pytest.mark.parametrize("resolution", [1, 2])
def test_coverage_is_one_on_a_global_grid(resolution):
    coverage = _remap(GLOBAL, resolution)["coverage"].to_numpy()
    assert np.all(np.abs(coverage - 1.0) < COVERAGE_TOL)


# ---------------------------------------------------------------------------
# 3. conservation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("path", "resolution"),
    [(GLOBAL, 2), (GEP, 2), (NORWAY, 3), (LAMBERT, 2), (STORE, 2)],
    ids=["global-0.25", "global-0.5", "norway", "lambert", "zarr-5deg"],
)
def test_conservation(path, resolution):
    field = _field(path)
    out = h3.remap_conservative(field, resolution)
    values = _points(path)["Values"].to_numpy(zero_copy_only=False).astype(float)
    area = _overlap_per_point(path, resolution)
    valid = ~np.isnan(values)
    expected = float(np.sum(values[valid] * area[valid]))
    hex_area = h3.cell_area_km2(out["h3"]).to_numpy(zero_copy_only=False)
    value = out["value"].to_numpy(zero_copy_only=False)
    ok = ~np.isnan(value)
    got = float(np.sum(value[ok] * out["coverage"].to_numpy()[ok] * hex_area[ok]))
    assert got == pytest.approx(expected, rel=1e-9)


def test_regional_grid_has_partial_hexagons_at_its_edge():
    out = _remap(NORWAY, 3)
    assert out["coverage"].to_pylist()
    assert min(out["coverage"].to_pylist()) < 1.0


# ---------------------------------------------------------------------------
# 4. the antimeridian
# ---------------------------------------------------------------------------


def test_both_global_grids_give_the_same_hexagons():
    # 0..359.5 and -180..179.75 are the same globe: the hexagons, and their centres, must agree
    a = sorted(_remap(GEP, 2)["h3"].to_pylist())
    b = sorted(_remap(GLOBAL, 2)["h3"].to_pylist())
    assert a == b


@pytest.mark.parametrize("path", [GLOBAL, GEP])
def test_hexagons_containing_points_either_side_of_the_antimeridian_are_complete(path):
    out = _constant(path, 2)
    centres = h3.cells(
        pa.array([0.0, 0.0, 30.0, -30.0, 0.0]),
        pa.array([179.9, -179.9, 179.5, -179.5, 180.0]),
        2,
    ).to_pylist()
    _assert_full(_by_hexagon(out), centres)


@pytest.mark.parametrize("path", [GLOBAL, GEP])
def test_every_hexagon_next_to_the_antimeridian_is_complete(path):
    out = _constant(path, 2)
    seam = out.filter(pc.greater(pc.abs(out["longitude"]), 175.0))
    assert seam.num_rows > 0
    cov = seam["coverage"].to_numpy()
    assert np.all(np.abs(cov - 1.0) < COVERAGE_TOL)
    assert np.all(np.abs(seam["value"].to_numpy() - CONSTANT) < 1e-9)


@pytest.mark.parametrize("path", [EAST, WEST])
def test_antimeridian_edge_files_give_finite_results(path):
    out = _remap(path, 2)
    assert out.num_rows > 0
    value = out["value"].to_numpy(zero_copy_only=False)
    assert np.all(np.isfinite(value[~pc.is_null(out["value"]).to_numpy()]))
    coverage = out["coverage"].to_numpy()
    assert np.all(np.isfinite(coverage))
    assert np.all((coverage >= 0) & (coverage <= 1 + COVERAGE_TOL))


# ---------------------------------------------------------------------------
# 5. the poles
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("resolution", [1, 2])
@pytest.mark.parametrize(("lat", "lon"), [(90.0, 0.0), (-90.0, 0.0), (90.0, 137.0), (-90.0, -45.0)])
def test_pole_hexagons_are_complete(resolution, lat, lon):
    cell = h3.cells([lat], [lon], resolution).to_pylist()
    by_hex = _by_hexagon(_constant(GLOBAL, resolution))
    _assert_full(by_hex, cell)


# ---------------------------------------------------------------------------
# 6. the pentagons
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("resolution", [1, 2])
def test_every_pentagon_is_complete(resolution):
    pentagons = h3.pentagons(resolution).to_pylist()
    assert len(pentagons) == 12
    by_hex = _by_hexagon(_constant(GLOBAL, resolution))
    _assert_full(by_hex, pentagons)


# ---------------------------------------------------------------------------
# 7. missing values
# ---------------------------------------------------------------------------


def test_missing_value_file_under_a_bitmap():
    """missing_values.grib marks 11772 points missing with a bitmap. Once get_data gives null there (PR #78) the
    hexagons over them renormalise over the valid cells; until then its 9999 placeholders are plain numbers."""
    field = _field(MISSING)
    values = _points(MISSING)["Values"]
    if values.null_count == 0:
        pytest.skip("get_data gives the bitmap's missing points as 9999, not null (needs PR #78)")
    assert values.null_count == field.get_numeric_parameter_or_default("numberOfMissing", -1)

    resolution = 3
    w = _weights_table(MISSING, resolution)
    hexes = w["h3"].to_numpy()
    point = w["point_index"].to_numpy()
    overlap = w["overlap_km2"].to_numpy()
    v = values.to_numpy(zero_copy_only=False).astype(float)
    valid = ~np.isnan(v[point])
    unique, inverse = np.unique(hexes, return_inverse=True)
    sw = np.bincount(inverse, weights=np.where(valid, overlap, 0.0), minlength=len(unique))
    swv = np.bincount(inverse, weights=np.where(valid, overlap * np.nan_to_num(v[point]), 0.0), minlength=len(unique))
    area = h3.cell_area_km2(pa.array(unique, pa.uint64())).to_numpy()

    out = _remap(MISSING, resolution).sort_by("h3")
    assert out["h3"].to_numpy().tolist() == unique.tolist()
    got_value = out["value"].to_numpy(zero_copy_only=False)
    got_coverage = out["coverage"].to_numpy()
    np.testing.assert_allclose(got_coverage, sw / area, rtol=1e-9, atol=1e-12)
    some = sw > 0
    np.testing.assert_allclose(got_value[some], swv[some] / sw[some], rtol=1e-9)
    assert np.isnan(got_value[~some]).all()  # wholly missing: null value
    assert (got_coverage[~some] == 0).all()
    # the bitmap really reaches the hexagons: some are partly covered by valid cells only
    assert ((sw > 0) & (sw < np.bincount(inverse, weights=overlap, minlength=len(unique)) * (1 - 1e-9))).any()


def test_no_bitmap_missing_value_is_data():
    """Without a bitmap a value equal to missingValue is data (PR #78 keeps it): it is averaged like any other."""
    values = _points(NO_BITMAP_MISSING)["Values"]
    assert values.null_count == 0


def _with_missing(resolution):
    """The global field with a block of nulls (lat > 60) and of NaN (10..15 N, west of Greenwich), and the expected
    values and coverage of every hexagon, recomputed from the overlap weights."""
    field_points = _points(GLOBAL)
    lat = field_points["Latitudes"].to_numpy()
    lon = field_points["Longitudes"].to_numpy()
    values = field_points["Values"].to_numpy(zero_copy_only=False).astype(float)
    null = lat > 60.0
    nan = (lat > 10.0) & (lat < 15.0) & (lon < 0.0)
    values = values.copy()
    values[nan] = np.nan
    missing = null | nan
    raw = pa.array(values, mask=null)

    w = _weights_table(GLOBAL, resolution)
    hexes = w["h3"].to_numpy()
    point = w["point_index"].to_numpy()
    overlap = w["overlap_km2"].to_numpy()
    valid = ~missing[point]
    unique, inverse = np.unique(hexes, return_inverse=True)
    v = np.where(valid, values[point], 0.0)
    sw = np.bincount(inverse, weights=overlap * valid, minlength=len(unique))
    swv = np.bincount(inverse, weights=overlap * valid * v, minlength=len(unique))
    area = h3.cell_area_km2(pa.array(unique)).to_numpy()
    expected = {
        int(h): ((swv[i] / sw[i]) if sw[i] > 0 else None, sw[i] / area[i]) for i, h in enumerate(unique)
    }
    weights = _weights(GLOBAL, resolution)
    got = pa.table(weights.apply(raw))
    return got, expected


def test_missing_values_are_left_out_of_the_mean_and_the_coverage():
    got, expected = _with_missing(2)
    checked_partial = 0
    for cell, value, coverage in zip(got["h3"].to_pylist(), got["value"].to_pylist(), got["coverage"].to_pylist()):
        want_value, want_coverage = expected[cell]
        assert coverage == pytest.approx(want_coverage, rel=1e-9, abs=1e-12)
        if want_value is None:
            assert value is None
        else:
            assert value == pytest.approx(want_value, rel=1e-9)
        if 0 < want_coverage < 1:
            checked_partial += 1
    assert checked_partial > 0  # hexagons straddling the edge of the missing block


def test_a_hexagon_wholly_over_missing_cells_is_null_with_coverage_zero():
    got, expected = _with_missing(2)
    empty = [cell for cell, (value, _) in expected.items() if value is None]
    assert empty, "the block of missing cells should contain whole hexagons"
    rows = {c: (v, cov) for c, v, cov in zip(got["h3"].to_pylist(), got["value"].to_pylist(), got["coverage"].to_pylist())}
    for cell in empty:
        assert rows[cell] == (None, 0.0)


# ---------------------------------------------------------------------------
# 8. a smooth field agrees with point binning
# ---------------------------------------------------------------------------


def test_conservative_values_agree_with_point_binning_on_a_smooth_field():
    points = _points(GLOBAL)
    cells = h3.cells(points["Latitudes"], points["Longitudes"], 2)
    binned = pa.table({"h3": cells, "v": points["Values"]}).group_by("h3").aggregate([("v", "mean")])
    binned_by = dict(zip(binned["h3"].to_pylist(), binned["v_mean"].to_pylist()))
    conservative = _by_hexagon(_remap(GLOBAL, 2))
    common = [c for c in conservative if c in binned_by and conservative[c][0] is not None]
    assert len(common) > 5000
    a = np.array([conservative[c][0] for c in common])
    b = np.array([binned_by[c] for c in common])
    assert np.corrcoef(a, b)[0, 1] > 0.99


# ---------------------------------------------------------------------------
# 9. the weights are built once per grid
# ---------------------------------------------------------------------------


def test_weights_are_built_once_for_messages_sharing_a_grid(monkeypatch):
    calls = []
    real = h3._core.h3_conservative_weights

    def counting(*args):
        calls.append(args[-1])
        return real(*args)

    monkeypatch.setattr(h3._core, "h3_conservative_weights", counting)
    reader = GribReader(GEP)
    reader.to_table(h3_resolution=1, h3_method="conservative")
    assert calls == [1]
    reader.to_table(h3_resolution=1, h3_method="conservative")  # a second call: still cached
    assert calls == [1]
    reader.to_table(h3_resolution=2, h3_method="conservative")  # another resolution: built
    assert calls == [1, 2]


# ---------------------------------------------------------------------------
# 10. API errors
# ---------------------------------------------------------------------------


def test_a_reduced_gaussian_grid_is_refused():
    fields = list(GribReader(OTHER))
    reduced = next(f for f in fields if f.get_string_parameter_or_default("gridType", "") == "reduced_gg")
    with pytest.raises(ValueError, match="structured grid"):
        h3.conservative_weights(reduced, 2)
    with pytest.raises(ValueError, match="structured grid"):
        GribReader(OTHER).to_table(h3_resolution=2, h3_method="conservative")


def test_conservative_needs_a_resolution():
    with pytest.raises(ValueError, match="needs h3_resolution"):
        GribReader(GLOBAL).to_table(h3_method="conservative")


def test_an_unknown_method_is_refused():
    with pytest.raises(ValueError, match="h3_method"):
        GribReader(GLOBAL).to_table(h3_resolution=2, h3_method="nearest")


def test_a_bad_resolution_is_refused():
    with pytest.raises((ValueError, TypeError)):
        GribReader(GLOBAL).to_table(h3_resolution=16, h3_method="conservative")


def test_locations_are_refused():
    locations = pa.table({"lat": [51.5], "lon": [-0.1]})
    with pytest.raises(ValueError, match="with_locations"):
        GribReader(GLOBAL).with_locations(locations).to_table(h3_resolution=2, h3_method="conservative")
    with pytest.raises(ValueError, match="with_locations"):
        GribReader(GLOBAL).to_table(h3_resolution=2, h3_method="conservative", with_locations=True)


def test_shapes_are_refused():
    uk = {"type": "Polygon", "coordinates": [[[-6, 50], [2, 50], [2, 56], [-6, 56], [-6, 50]]]}
    with pytest.raises(ValueError, match="with_shapes"):
        GribReader(GLOBAL).with_shapes({"uk": uk}).to_table(h3_resolution=2, h3_method="conservative")


def test_with_h3_is_refused():
    with pytest.raises(ValueError, match="with_h3"):
        GribReader(GLOBAL).with_h3([0x85283473FFFFFFF]).to_table(h3_resolution=2, h3_method="conservative")


def test_geometry_is_refused():
    with pytest.raises(ValueError, match="geometry"):
        GribReader(GLOBAL).to_table(h3_resolution=2, h3_method="conservative", geometry="point")


def test_normalized_parquet_is_refused(tmp_path):
    with pytest.raises(ValueError, match="normalized"):
        GribReader(GLOBAL).to_parquet(
            tmp_path / "n", layout="normalized", h3_resolution=2, h3_method="conservative"
        )


# ---------------------------------------------------------------------------
# 11. the shape of the output
# ---------------------------------------------------------------------------


def test_columns_are_identity_then_the_hexagon_columns():
    table = GribReader(GLOBAL).to_table(h3_resolution=2, h3_method="conservative")
    names = table.column_names
    assert names[:8] == [
        "message_id",
        "shortName",
        "parameterId",
        "step",
        "startStep",
        "level",
        "typeOfLevel",
        "datetime",
    ]
    assert names[-5:] == ["Latitudes", "Longitudes", "Values", "coverage", "h3"]
    assert table.schema.field("h3").type == pa.uint64()
    assert table.schema.field("coverage").type == pa.float64()
    assert table.schema.field("Values").type == pa.float64()


def test_v1_names():
    table = GribReader(GLOBAL).to_table(h3_resolution=2, h3_method="conservative", names="v1")
    assert table.column_names[-5:] == ["latitude", "longitude", "value", "coverage", "h3"]


def test_legacy_names_are_the_default():
    table = GribReader(GLOBAL).to_table(h3_resolution=2, h3_method="conservative", names="legacy")
    assert table.column_names[-5:] == ["Latitudes", "Longitudes", "Values", "coverage", "h3"]


def test_rows_are_one_per_hexagon_sorted_by_h3():
    table = GribReader(GLOBAL).to_table(h3_resolution=2, h3_method="conservative")
    h3s = table["h3"].to_pylist()
    assert h3s == sorted(h3s)
    assert len(set(h3s)) == len(h3s)
    assert h3s == _remap(GLOBAL, 2)["h3"].to_pylist()


def test_to_table_values_are_remap_conservative_values():
    table = GribReader(GLOBAL).to_table(h3_resolution=2, h3_method="conservative")
    ref = _remap(GLOBAL, 2)
    assert table["Values"].to_pylist() == ref["value"].to_pylist()
    assert table["coverage"].to_pylist() == ref["coverage"].to_pylist()


def test_longitudes_file_is_applied_to_the_conservative_centres_as_to_points():
    points = GribReader(GEP).to_table(h3_resolution=2, longitudes="file")
    conservative = GribReader(GEP).to_table(h3_resolution=2, h3_method="conservative", longitudes="file")
    assert min(points["Longitudes"].to_pylist()) >= 0.0
    assert min(conservative["Longitudes"].to_pylist()) >= 0.0


def test_h3_resolution_auto_is_the_suggested_resolution():
    field = _field(GLOBAL)
    want = h3.suggest_h3_resolution(field, method="bin")
    table = GribReader(GLOBAL).to_table(h3_resolution="auto", h3_method="conservative", names="v1")
    ref = h3.remap_conservative(field, want)
    assert table["h3"].to_pylist() == ref["h3"].to_pylist()
    assert table["value"].to_pylist() == ref["value"].to_pylist()


def test_empty_reader_gives_an_empty_table_with_the_same_schema():
    full = GribReader(GLOBAL).to_table(h3_resolution=2, h3_method="conservative")
    empty = GribReader(GLOBAL).where(shortName="no-such-parameter").to_table(
        h3_resolution=2, h3_method="conservative"
    )
    assert empty.num_rows == 0
    assert empty.schema.names == full.schema.names
    assert [str(t) for t in empty.schema.types] == [str(t) for t in full.schema.types]


def test_to_parquet_round_trip_equals_to_table(tmp_path):
    reader = GribReader(GLOBAL)
    expected = reader.to_table(h3_resolution=2, h3_method="conservative")
    out = tmp_path / "c.parquet"
    GribReader(GLOBAL).to_parquet(out, single_file=True, h3_resolution=2, h3_method="conservative")
    back = pq.read_table(out)
    assert back.column_names == expected.column_names
    assert back["h3"].to_pylist() == expected["h3"].to_pylist()
    assert back["Values"].to_pylist() == expected["Values"].to_pylist()
    assert back["coverage"].to_pylist() == expected["coverage"].to_pylist()
    assert back["Latitudes"].to_pylist() == expected["Latitudes"].to_pylist()


def test_cli_writes_the_same_table(tmp_path):
    out = tmp_path / "cli.parquet"
    code = cli.main(
        ["convert", GLOBAL, "--h3-resolution", "2", "--h3-method", "conservative", "-o", str(out)]
    )
    assert code == 0
    cli_table = pq.read_table(out)
    ref = GribReader(GLOBAL).to_table(h3_resolution=2, h3_method="conservative")
    assert cli_table["h3"].to_pylist() == ref["h3"].to_pylist()
    assert cli_table["coverage"].to_pylist() == pytest.approx(ref["coverage"].to_pylist(), rel=1e-12)
    assert cli_table["Values"].to_pylist() == pytest.approx(ref["Values"].to_pylist(), rel=1e-12)


def test_cli_rejects_an_unknown_method(capsys):
    with pytest.raises(SystemExit):
        cli.main(["convert", GLOBAL, "--h3-resolution", "2", "--h3-method", "nearest"])


# ---------------------------------------------------------------------------
# 12. projected grids and Zarr
# ---------------------------------------------------------------------------


def test_lambert_weights_are_non_empty_and_coverage_is_bounded():
    out = _remap(LAMBERT, 2)
    assert out.num_rows > 0
    coverage = out["coverage"].to_numpy()
    assert np.all((coverage >= 0) & (coverage <= 1 + COVERAGE_TOL))


def test_zarr_conservative_to_table():
    table = ZarrReader(STORE).to_table(h3_resolution=1, h3_method="conservative")
    assert table.num_rows > 0
    assert table.column_names[-5:] == ["Latitudes", "Longitudes", "Values", "coverage", "h3"]
    # sorted by h3 within each message (the store holds several time steps)
    for message_id in set(table["message_id"].to_pylist()):
        h3s = table.filter(pc.equal(table["message_id"], message_id))["h3"].to_pylist()
        assert h3s == sorted(h3s)
