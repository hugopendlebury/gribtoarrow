"""Weighted means against the same computed by polars from the table of all the places."""

from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.parquet as pq
import pytest
from test_ensemble import SHIFTS, as_member, message

import gribtoarrow as gta
from gribtoarrow import GribReader, cli

HERE = Path(__file__).parent
GEFS = HERE / "gep01.t00z.pgrb2a.0p50.f003"
MASKED = HERE / "missing_values.grib"
OTHER = HERE / "other_grids_small.grib2"  # polar stereographic, reduced Gaussian, rotated lat / lon
LAMBERT = HERE / "lambert_small.grib2"
STORE = HERE / "data/zarr/stores/era5_like_v2.zarr"
PLACES = pa.table(
    {
        "lat": [59.9, 58.2, 60.4, -33.9, 59.9],
        "lon": [10.7, 8.0, 5.3, 151.2, 10.7],
        "zone": ["NO1", "NO2", "NO2", "AU", "all"],
        "people": [700, 110, 290, 5000, 1],
    }
)
BOX = {"type": "Polygon", "coordinates": [[[4, 58], [12, 58], [12, 62.2], [4, 62.2], [4, 58]]]}
NORTH = {"type": "Polygon", "coordinates": [[[5, 60], [30, 60], [30, 85], [5, 85], [5, 60]]]}


def box(west, south, east, north):
    return {"type": "Polygon", "coordinates": [[[west, south], [east, south], [east, north], [west, north], [west, south]]]}


def rows(table, *by):
    return {tuple(row[name] for name in by): (row["value"], row["coverage"]) for row in table.to_pylist()}


def by_polars(table, weight, *by):
    frame = pl.from_arrow(table).with_columns(w=weight).filter(pl.col("value").is_not_null())
    return frame.group_by("message_id", *by).agg(((pl.col("value") * pl.col("w")).sum() / pl.col("w").sum()).alias("mean"))


# ---------------------------------------------------------------------------------------------------------------------
# locations


def test_against_polars():
    reader = GribReader(GEFS).with_locations(PLACES)
    got = gta.weighted_mean(reader, by="zone", weight="people")
    table = reader.to_table()
    wanted = {tuple(r[:2]): r[2] for r in by_polars(table, pl.col("people"), "zone").rows()}
    # (fields of the soil have no value at places in the sea)
    share = pl.col("people").filter(pl.col("value").is_not_null()).sum() / pl.col("people").sum()
    shares = {tuple(r[:2]): r[2] for r in pl.from_arrow(table).group_by("message_id", "zone").agg(share).rows()}
    assert got.num_rows == len(shares) == 4 * len(set(table["message_id"].to_pylist()))
    for key, (value, coverage) in rows(got, "message_id", "zone").items():
        assert value == (pytest.approx(wanted[key], rel=1e-12) if key in wanted else None)
        assert coverage == pytest.approx(shares[key])
    assert min(shares.values()) < 1
    columns = [c for c in table.column_names if c in got.column_names and c != "value"]
    assert got.column_names == [*[c for c in columns if c != "zone"], "zone", "value", "coverage"]
    for name in columns:
        assert got.schema.field(name).type == table.schema.field(name).type
    # the same from the table, and from Parquet files
    assert gta.weighted_mean(table, by="zone", weight="people").num_rows == got.num_rows
    assert rows(gta.weighted_mean(table, by="zone", weight="people"), "message_id", "zone") == rows(got, "message_id", "zone")


def test_known_numbers():
    table = pa.table({"shortName": ["2t"] * 3 + ["2d"] * 3, "zone": ["a", "a", "b"] * 2, "mw": [1, 3, 5] * 2,
                      "value": [10.0, 20.0, 7.0, None, 4.0, float("nan")]})  # fmt: skip
    got = gta.weighted_mean(table, by="zone", weight="mw")
    assert rows(got, "shortName", "zone") == {
        ("2t", "a"): (17.5, 1.0), ("2t", "b"): (7.0, 1.0), ("2d", "a"): (4.0, 0.75), ("2d", "b"): (None, 0.0),
    }  # fmt: skip
    got = gta.weighted_mean(table, "2t", weight="mw")
    assert got.select(["value", "coverage"]).to_pylist() == [{"value": 105 / 9, "coverage": 1.0}]
    total = gta.weighted_mean(table, by="zone", statistic="sum")
    assert rows(total, "shortName", "zone") == {
        ("2t", "a"): (30.0, 1.0), ("2t", "b"): (7.0, 1.0), ("2d", "a"): (4.0, 0.5), ("2d", "b"): (None, 0.0),
    }  # fmt: skip
    assert gta.weighted_mean(table, "2t", weight="mw", statistic="sum")["value"].to_pylist() == [105.0]


def test_order():
    """Fields and groups in the order of the table, also when there are many."""
    zones = [f"z{i * 7919 % 1000}" for i in range(1000)]
    table = pa.table({"shortName": ["a"] * 1000 + ["b"] * 1000, "zone": zones * 2, "value": [float(i) for i in range(2000)]})
    got = gta.weighted_mean(table.append_column("w", [[1] * 2000]), by="zone", weight="w")
    assert got["zone"].to_pylist() == zones * 2
    assert got["value"].to_pylist() == table["value"].to_pylist()


def test_outside_the_grid():
    """A location outside the grid lowers the coverage, and a group of them has a row without a value."""
    places = pa.table({"lat": [39.0, 51.5, 51.5], "lon": [-97.0, 0.0, 0.0], "zone": ["a", "a", "b"], "w": [3, 1, 1]})
    inside = pa.table({"lat": [39.0], "lon": [-97.0]})
    reader = GribReader(LAMBERT).with_locations(places)
    table = reader.to_table()
    if not table.num_rows:
        lat, lon = (next(iter(GribReader(LAMBERT))).get_data()[c][1500].as_py() for c in ("Latitudes", "Longitudes"))
        places = places.set_column(0, "lat", [[lat, 51.5, 51.5]]).set_column(1, "lon", [[lon, 0.0, 0.0]])
        inside = places.slice(0, 1)
        reader = GribReader(LAMBERT).with_locations(places)
        table = reader.to_table()
    got = gta.weighted_mean(reader, by="zone", weight="w")
    first = GribReader(LAMBERT).with_locations(inside).to_table()["value"][0].as_py()
    assert rows(got.slice(0, 2), "zone") == {("a",): (first, 0.75), ("b",): (None, 0.0)}
    # a table does not have them, unless it is told
    assert rows(gta.weighted_mean(table, by="zone", weight="w").slice(0, 1), "zone") == {("a",): (first, 1.0)}
    told = gta.weighted_mean(table, by="zone", weight="w", locations=places)
    assert told.to_pylist() == got.to_pylist()
    with pytest.raises(ValueError, match="more places"):
        gta.weighted_mean(table, by="zone", weight="w", locations=places.slice(1).set_column(2, "zone", [["a", "b"]]))


@pytest.mark.parametrize("source", [LAMBERT, STORE], ids=["grib", "zarr"])
def test_all_outside_the_grid(source, tmp_path):
    far = pa.table({"lat": [None], "lon": [0.0], "w": [2.0]}, schema=pa.schema({"lat": pa.float64(), "lon": pa.float64(), "w": pa.float64()}))
    got = gta.weighted_mean(gta.open(str(source)).with_locations(far), weight="w")
    n = sum(1 for _ in gta.open(str(source)))
    assert got["value"].to_pylist() == [None] * n
    assert got["coverage"].to_pylist() == [0.0] * n
    somewhere = next(iter(gta.open(str(source)))).get_data()
    near = pa.table({"lat": somewhere["Latitudes"].slice(0, 1), "lon": somewhere["Longitudes"].slice(0, 1), "w": [2.0]})
    wanted = gta.weighted_mean(gta.open(str(source)).with_locations(near), weight="w")
    assert got.drop_columns(["value", "coverage"]).to_pylist() == wanted.drop_columns(["value", "coverage"]).to_pylist()
    assert got.schema == wanted.schema


def test_derived_fields():
    """Of a reader with derived fields, and of their table."""
    data = next(iter(GribReader(HERE / "windows_temperature_ecmwf.grib2"))).get_data()
    places = pa.table({"lat": data["Latitudes"].slice(0, 3), "lon": data["Longitudes"].slice(0, 3), "w": [1, 2, 3]})
    reader = GribReader(HERE / "windows_temperature_ecmwf.grib2").with_locations(places)
    reader = reader.with_derived(gta.averaged("2t"), original="drop")
    table = reader.to_table()
    got = gta.weighted_mean(reader, weight="w")
    assert got.num_rows == table.num_rows // 3
    assert True in got["derived"].to_pylist()
    for i, row in enumerate(got.to_pylist()):
        a, b, c = table["value"].to_pylist()[3 * i : 3 * i + 3]
        assert row["value"] == pytest.approx((a + 2 * b + 3 * c) / 6)
    assert gta.weighted_mean(table, weight="w")["value"].to_pylist() == got["value"].to_pylist()
    # degree days at each place first, then their mean
    days = gta.time_degree_days(GribReader(HERE / "windows_temperature_ecmwf.grib2").with_locations(places), base=18)
    a, b, c = days["value"].to_pylist()[:3]
    assert gta.weighted_mean(days, weight="w", locations=places)["value"][0].as_py() == pytest.approx((a + 2 * b + 3 * c) / 6)


def test_ensemble(tmp_path):
    """The mean of a zone for each member, and then the percentiles."""
    t2m = message("2t")
    for member, shift in SHIFTS.items():
        (tmp_path / f"gep{member:02}.grib2").write_bytes(as_member(t2m, member, shift))
    members = gta.open(str(tmp_path / "gep*")).with_locations(PLACES)
    zones = gta.weighted_mean(members, by="zone", weight="people")
    assert zones.num_rows == 4 * len(SHIFTS)
    got = gta.ensemble_statistics(zones, statistics=["mean", "median", "max"])
    control = rows(gta.weighted_mean(GribReader(tmp_path / "gep00.grib2").with_locations(PLACES), by="zone", weight="people"), "zone")
    assert got["zone"].to_pylist() == ["NO1", "NO2", "AU", "all"]
    for row in got.to_pylist():
        value = control[(row["zone"],)][0]
        assert row["median"] - value == pytest.approx(1, abs=1e-3)
        assert row["max"] - value == pytest.approx(7.25, abs=1e-3)
        assert (row["members"], row["coverage"]) == (5, 1.0)
    # members which differ in their coverage: the lowest
    coverage = zones["coverage"].to_pylist()
    coverage[5] = 0.5
    less = zones.set_column(zones.column_names.index("coverage"), "coverage", [coverage])
    assert gta.ensemble_statistics(less)["coverage"].to_pylist() == [1.0, 0.5, 1.0, 1.0]


def test_parquet(tmp_path):
    reader = GribReader(GEFS).where(variable="2t").with_locations(PLACES)
    pq.write_table(reader.to_table(), tmp_path / "values.parquet")
    got = gta.weighted_mean(str(tmp_path / "values.parquet"), by=["zone"], weight="people")
    assert rows(got, "zone") == rows(gta.weighted_mean(reader, by="zone", weight="people"), "zone")
    # whole grids in Parquet files are read at the locations
    GribReader(GEFS).where(variable="2t").to_parquet(tmp_path / "grid")
    again = gta.weighted_mean(gta.open_table(tmp_path / "grid").with_locations(PLACES), by="zone", weight="people")
    assert rows(again, "zone") == rows(got, "zone")


# ---------------------------------------------------------------------------------------------------------------------
# shapes


@pytest.mark.parametrize("cells", ["centre", "fraction"])
def test_shapes(cells):
    shapes = {"south": BOX, "north": NORTH}
    reader = GribReader(GEFS).with_shapes(shapes, cells=cells)
    got = gta.weighted_mean(reader, ["2t", "prmsl"])
    weight = pl.col("latitude").radians().cos() * (pl.col("fraction") if cells == "fraction" else 1.0)
    table = reader.to_table()
    wanted = {tuple(r[:2]): r[2] for r in by_polars(table, weight, "shape").rows()}
    for key, (value, coverage) in rows(got, "message_id", "shape").items():
        assert value == pytest.approx(wanted[key], rel=1e-12)
        assert coverage == 1
    assert set(got["shape"].to_pylist()) == set(shapes)
    again = gta.weighted_mean(table, ["2t", "prmsl"])
    assert rows(again, "message_id", "shape").keys() == rows(got, "message_id", "shape").keys()
    for key, (value, _) in rows(again, "message_id", "shape").items():
        assert value == pytest.approx(wanted[key], rel=1e-12)


def test_shapes_in_groups_and_again():
    collection = {
        "type": "FeatureCollection",
        "features": [
            {"type": "Feature", "properties": {"zone": z, "mw": mw}, "geometry": g}
            for z, mw, g in (("a", 1, box(4, 58, 8, 62)), ("a", 2, box(8.2, 58, 12, 62)), ("b", 3, box(20, 10, 25, 15)))
        ],
    }
    reader = GribReader(GEFS).where(variable="2t").with_shapes(collection, properties=True)
    together = gta.weighted_mean(reader, by="zone")
    wanted = {r[1]: r[2] for r in by_polars(reader.to_table(), pl.col("latitude").radians().cos(), "zone").rows()}
    assert {k[0]: v[0] for k, v in rows(together, "zone").items()} == pytest.approx(wanted)
    each = gta.weighted_mean(reader, by=["shape_id", "zone", "mw"])
    a, b, c = each["value"].to_pylist()
    again = gta.weighted_mean(each, by="zone", weight="mw")
    assert {k[0]: v[0] for k, v in rows(again, "zone").items()} == pytest.approx({"a": (a + 2 * b) / 3, "b": c})


def test_masked_points():
    reader = GribReader(MASKED)
    data = next(iter(reader)).get_data()
    lats, lons = data["Latitudes"].to_pylist(), data["Longitudes"].to_pylist()
    shape = {"all": box(min(lons) + 0.1, min(lats) + 0.1, max(lons) - 0.1, max(lats) - 0.1)}
    reader = reader.with_shapes(shape)
    got = gta.weighted_mean(reader)
    table = pl.from_arrow(reader.to_table()).with_columns(w=pl.col("latitude").radians().cos())
    share = table.group_by("message_id", maintain_order=True).agg(pl.col("w").filter(pl.col("value").is_not_null()).sum() / pl.col("w").sum())
    assert got["coverage"].to_pylist() == pytest.approx(share["w"].to_list())
    assert 0 < got["coverage"][0].as_py() < 1


def cell_areas(field):
    """The area in km2 of each cell, as the conservative remapping to hexagons cuts them up."""
    return dict(pl.from_arrow(gta.h3.conservative_weights(field, 4)).group_by("point_index").agg(pl.col("overlap_km2").sum()).rows())


@pytest.mark.parametrize("path, position", [(LAMBERT, 0), (LAMBERT, 1), (OTHER, 0), (OTHER, 2)])
def test_areas_of_projected_grids(path, position):
    """Lambert (one and two standard parallels), polar stereographic and rotated: the areas against the real cells."""
    fields = {f.grid_id: f for f in GribReader(path)}
    field = list(fields.values())[position]
    data = field.get_data()
    table = pa.table({"latitude": data["Latitudes"], "longitude": data["Longitudes"]})
    from gribtoarrow._weighted import _Areas

    weights = _Areas().of(field, table).to_pylist()
    # The cells to compare with have straight sides in latitude and longitude, which is no good around the pole. The
    # last row of the polar stereographic and the rotated grid is on a meridian through it.
    latitudes, last = data["Latitudes"].to_pylist(), data.num_rows - field._h3_grid()[2][1]
    ratios = [weights[i] / area for i, area in cell_areas(field).items() if latitudes[i] < 80 and i < last]
    middle = sorted(ratios)[len(ratios) // 2]
    assert len(ratios) > 100
    assert max(ratios) / middle < 1.01 and min(ratios) / middle > 0.99
    with pytest.raises(ValueError, match="area of the grid cells is not known"):
        _Areas.checked(table, [])


def test_reduced_grid():
    """The cells of a whole reduced Gaussian grid: a row has the area of its zone, however many points it has."""
    import math

    from gribtoarrow._weighted import _Areas

    field = [f for f in GribReader(OTHER) if f.get_string_parameter_or_default("gridType") == "reduced_gg"][0]
    data = field.get_data()
    table = pa.table({"latitude": data["Latitudes"], "longitude": data["Longitudes"]})
    frame = pl.DataFrame({"lat": data["Latitudes"].to_pylist(), "w": _Areas().of(field, table).to_pylist()})
    zones = frame.group_by("lat").agg(pl.col("w").sum(), pl.len())
    assert zones["len"].n_unique() > 2
    for latitude, total, _ in zones.rows():
        assert total == pytest.approx(360 * math.cos(math.radians(latitude)), rel=2e-3)
    with pytest.raises(ValueError, match="area of the grid cells is not known"):
        _Areas.checked(table, [])


def test_zarr():
    reader = gta.open(str(STORE)).with_shapes({"box": box(-60, -60, 60, 70)})
    got = gta.weighted_mean(reader)
    wanted = {r[0]: r[2] for r in by_polars(reader.to_table(), pl.col("latitude").radians().cos(), "shape").rows()}
    for key, (value, coverage) in rows(got, "message_id").items():
        assert value == (None if coverage == 0 else pytest.approx(wanted[key[0]]))


# ---------------------------------------------------------------------------------------------------------------------
# errors


@pytest.mark.parametrize("weights, problem", [
    ([1, -1, 1, 1, 1], "negative"), ([1, None, 1, 1, 1], "missing"), ([1.0, float("nan"), 1, 1, 1], "not finite"),
    ([1, 1, 1, 0, 1], "add up to 0"), (["x"] * 5, "must be numbers"),
])  # fmt: skip
def test_bad_weights(weights, problem):
    places = PLACES.set_column(3, "people", [weights])
    with pytest.raises(ValueError, match=problem):
        gta.weighted_mean(GribReader(GEFS).with_locations(places), "2t", by="zone", weight="people")


def test_errors():
    at = GribReader(GEFS).with_locations(PLACES)
    with pytest.raises(ValueError, match="weight= is needed"):
        gta.weighted_mean(at, by="zone")
    with pytest.raises(ValueError, match="no column 'zones'"):
        gta.weighted_mean(at, by="zones", weight="people")
    with pytest.raises(ValueError, match="no places"):
        gta.weighted_mean(GribReader(GEFS), by="zone", weight="people")
    with pytest.raises(ValueError, match="of 'nope' found"):
        gta.weighted_mean(at, "nope", by="zone", weight="people")
    with pytest.raises(ValueError, match="idw"):
        gta.weighted_mean(GribReader(GEFS).with_locations(PLACES, neighbours=3), by="zone", weight="people")
    with pytest.raises(ValueError, match="of the result already"):
        gta.weighted_mean(at, by="step", weight="people")
    inside = GribReader(GEFS).with_shapes(BOX)
    with pytest.raises(ValueError, match="weighted by area"):
        gta.weighted_mean(inside, weight="people")
    with pytest.raises(ValueError, match="is for locations"):
        gta.weighted_mean(inside, statistic="sum")


# ---------------------------------------------------------------------------------------------------------------------
# command line


def test_cli(tmp_path, capsys):
    zones = tmp_path / "zones.csv"
    pa_csv.write_csv(PLACES, zones)
    out = tmp_path / "means.parquet"
    arguments = ["mean", str(GEFS), "--where", "variable=2t", "--locations", str(zones)]
    assert cli.main([*arguments, "--by", "zone", "--weight", "people", "-o", str(out)]) == 0
    got = pq.read_table(out)
    wanted = gta.weighted_mean(GribReader(GEFS).with_locations(PLACES), "2t", by="zone", weight="people")
    assert got.column_names == ["file", *wanted.column_names]
    assert rows(got, "zone") == rows(wanted, "zone")
    assert cli.main([*arguments, "--by", "zone"]) == cli.EXIT_USAGE
    assert cli.main(["mean", str(GEFS)]) == cli.EXIT_USAGE
    shapes = str(HERE / "data/shapes/basic.geojson")
    assert cli.main(["mean", str(GEFS), "--where", "variable=2t", "--shapes", shapes, "--label", "name", "-o", str(out)]) == 0
    wanted = gta.weighted_mean(GribReader(GEFS).with_shapes(shapes, label="name"), "2t")
    assert pq.read_table(out)["value"].to_pylist() == wanted["value"].to_pylist()
    assert cli.main(["mean", str(GEFS), "--where", "variable=nope", "--shapes", shapes]) == 0
    capsys.readouterr()
