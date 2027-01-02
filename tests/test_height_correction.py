"""with_locations(height=...): the 2 m temperature corrected for the height of the locations above the model's ground. The
GRIB messages are written here, on a small grid whose ground and temperatures are known."""

import json
import struct
from pathlib import Path

import pyarrow as pa
import pytest

import gribtoarrow as gta
from gribtoarrow import GribReader, _core, cli

LATS, LONS = [48.0, 47.0, 46.0, 45.0], [5.0, 6.0, 7.0, 8.0, 9.0]
NCEP, ECMWF = 7, 98
TMP, DPT, HGT, GEOPOTENTIAL = (0, 0), (0, 6), (3, 5), (3, 4)
GROUND = [100.0 * i + 7.0 * (i % 3) for i in range(20)]  # m
AIR = [270.0 + 0.5 * i for i in range(20)]  # K


def message(values, parameter, level=None, step=0, centre=NCEP, lons=LONS, derived=None, mask=None, member=None):
    """A GRIB2 message of simple packing: 32 bits, to 0.001."""
    micro = lambda x: round(x * 1e6)  # noqa: E731
    n = len(values)
    out = struct.pack(">IBHHBBBHBBBBBBB", 21, 1, centre, 0, 2, 0, 1, 2026, 1, 1, 0, 0, 0, 0, 1)
    grid = struct.pack(">BBIBIBI", 6, 0, 0, 0, 0, 0, 0)
    grid += struct.pack(">IIIIIIBIIIIB", len(lons), n // len(lons), 0, 0xFFFFFFFF, micro(LATS[0]), micro(lons[0]), 0x30,
                        micro(LATS[-1]), micro(lons[-1]), micro(lons[1] - lons[0]), micro(1), 0)  # fmt: skip
    out += struct.pack(">IBBIBBH", 14 + len(grid), 3, 0, n, 0, 0, 0) + grid
    surface = (1, 0, 0) if level is None else (103, 0, level)
    product = struct.pack(">BBBBBHBBI", *parameter, 2, 0, 96, 0, 0, 1, step)
    product += struct.pack(">BBIBBI", *surface, 255, 255, 0xFFFFFFFF)
    if derived is not None:
        product += struct.pack(">BB", derived, 30)
    if member is not None:
        product += struct.pack(">BBB", 3, member, 30)
    out += struct.pack(">IBHH", 9 + len(product), 4, 0, 1 if member is not None else 0 if derived is None else 2) + product
    kept = [v for i, v in enumerate(values) if mask is None or i not in mask]
    low = min(kept)
    out += struct.pack(">IBIHfHHBB", 21, 5, len(kept), 0, round(low * 1000), 0, 3, 32, 0)
    if mask is None:
        out += struct.pack(">IBB", 6, 6, 255)
    else:
        bits = "".join("0" if i in mask else "1" for i in range(n)).ljust((n + 7) // 8 * 8, "0")
        out += struct.pack(">IBB", 6 + len(bits) // 8, 6, 0) + int(bits, 2).to_bytes(len(bits) // 8, "big")
    data = b"".join((round(v * 1000) - round(low * 1000)).to_bytes(4, "big") for v in kept)
    out += struct.pack(">IB", 5 + len(data), 7) + data + b"7777"
    return b"GRIB\0\0\0\2" + struct.pack(">Q", 16 + len(out)) + out


AIR_12 = message(AIR, TMP, 2, 12)
OROGRAPHY = message(GROUND, HGT)
DEW = message([a - 3 for a in AIR], DPT, 2, 12)

# on the grid points 6 (47 N, 6 E) and 13 (46 N, 8 E), and one outside the grid
STATIONS = pa.table({"name": ["valley", "peak", "far"], "lat": [47.1, 46.2, 10.0], "lon": [6.1, 367.9, 6.0], "elevation": [50, 2000, 0]})
POINTS = [6, 13]


@pytest.fixture
def gfs(tmp_path):
    path = tmp_path / "gfs.f012"
    path.write_bytes(DEW + AIR_12 + OROGRAPHY)
    return path


def column(table, name, variable="2t"):
    return [row[name] for row in table.to_pylist() if row["shortName"] == variable]


def expected(rate=6.5, points=POINTS, heights=(50, 2000)):
    return [AIR[p] - rate / 1000 * (h - GROUND[p]) for p, h in zip(points, heights)]


def test_the_2m_temperature_is_corrected_and_nothing_else(gfs):
    table = GribReader(gfs).with_locations(STATIONS, height="elevation").to_table()
    assert column(table, "value") == pytest.approx(expected(), abs=2e-3)
    assert column(table, "uncorrected_value") == pytest.approx([AIR[p] for p in POINTS], abs=1e-3)
    assert column(table, "height_difference") == pytest.approx([50 - GROUND[6], 2000 - GROUND[13]], abs=2e-3)
    assert column(table, "value")[0] > AIR[6] and column(table, "value")[1] < AIR[13]  # warmer below the model's ground
    plain = GribReader(gfs).with_locations(STATIONS).to_table()
    for other in ("2d", "orog"):
        assert column(table, "value", other) == column(plain, "value", other)
        assert column(table, "uncorrected_value", other) == column(table, "height_difference", other) == [None, None]
    assert "uncorrected_value" not in plain.column_names  # off by default


def test_the_rate_is_the_users(gfs):
    table = GribReader(gfs).with_locations(STATIONS, height="elevation", lapse_rate=5).to_table()
    assert column(table, "value") == pytest.approx(expected(5), abs=2e-3)
    table = GribReader(gfs).with_locations(STATIONS, height="elevation", lapse_rate=0).to_table()
    assert column(table, "value") == column(table, "uncorrected_value")


def test_where_does_not_hide_the_height_of_the_model(gfs):
    one = GribReader(gfs).where(variable="2t").with_locations(STATIONS, height="elevation").to_table()
    two = GribReader(gfs).with_locations(STATIONS, height="elevation").where(variable="2t").to_table()
    memory = GribReader.from_bytes(gfs.read_bytes()).where(variable="2t").with_locations(STATIONS, height="elevation")
    several = GribReader([gfs]).where(variable="2t").with_locations(STATIONS, height="elevation")
    for table in (one, two, memory.to_table(), memory.to_table(), several.to_table()):
        assert set(table["shortName"].to_pylist()) == {"2t"}
        assert column(table, "value") == pytest.approx(expected(), abs=2e-3)


def test_model_height_of_another_source(tmp_path):
    """A geopotential, as ECMWF has it, in a file of its own."""
    geopotential = message([h * 9.80665 for h in GROUND], GEOPOTENTIAL, centre=ECMWF)
    forecast = message(AIR, TMP, 2, 12, centre=ECMWF)
    path = tmp_path / "step0.grib2"
    path.write_bytes(message(AIR, TMP, 2, 0, centre=ECMWF) + geopotential)
    for source in (path, str(path), gta.open(path), gta.open(geopotential), gta.open(path).where(variable="z")):
        reader = GribReader.from_bytes(forecast).with_locations(STATIONS, height="elevation", model_height=source)
        assert column(reader.to_table(), "value") == pytest.approx(expected(), abs=2e-3)


@pytest.mark.parametrize("options", [{"interpolate": "bilinear"}, {"interpolate": "idw", "neighbours": 3}, {"neighbours": 3}])
def test_the_ground_has_the_weights_of_the_value(gfs, options):
    table = GribReader(gfs).with_locations(STATIONS, height="elevation", **options).to_table()
    ground, before = column(table, "value", "orog"), column(table, "uncorrected_value")
    heights = column(table, "elevation")
    assert len(before) == (6 if options == {"neighbours": 3} else 2)
    want = [v - 0.0065 * (h - g) for v, h, g in zip(before, heights, ground)]
    assert column(table, "value") == pytest.approx(want, abs=1e-9)


def test_a_location_without_a_near_point_stays_null(gfs):
    table = GribReader(gfs).with_locations(STATIONS, height="elevation", max_distance=15).to_table()
    assert column(table, "value") == [pytest.approx(expected()[0], abs=2e-3), None]
    assert column(table, "height_difference")[1] is None


def test_conversions_apply_to_the_corrected_value(gfs):
    def convert(**operation):
        names = ["addition_value", "subtraction_value", "multiplication_value", "division_value", "ceiling_value"]
        return pa.table({"parameterId": [167, 228002], **{n: pa.array([operation.get(n)] * 2, pa.float64()) for n in names}})

    for first in (True, False):
        reader = GribReader(gfs)
        celsius = convert(subtraction_value=273.15)
        reader = reader.with_conversions(celsius) if first else reader
        reader = reader.with_locations(STATIONS, height="elevation")
        table = (reader if first else reader.with_conversions(celsius)).to_table()
        assert column(table, "value") == pytest.approx([x - 273.15 for x in expected()], abs=2e-3)
    table = GribReader(gfs).with_conversions(convert(multiplication_value=1.8)).with_locations(STATIONS, height="elevation").to_table()
    assert column(table, "value") == pytest.approx([x * 1.8 for x in expected()], abs=4e-3)
    table = GribReader(gfs).with_conversions(convert(division_value=2)).with_locations(STATIONS, height="elevation").to_table()
    assert column(table, "value") == pytest.approx([x / 2 for x in expected()], abs=2e-3)


def test_the_spread_of_an_ensemble_is_not_a_temperature():
    data = message(AIR, TMP, 2, 12, derived=0) + message([1.0 + i for i in range(20)], TMP, 2, 12, derived=4) + OROGRAPHY
    table = gta.open(data).with_locations(STATIONS, height="elevation").to_table()
    assert column(table, "height_difference")[2:] == [None, None]
    assert column(table, "value")[2:] == [7.0, 14.0]
    assert column(table, "value")[:2] == pytest.approx(expected(), abs=2e-3)


def test_ensemble_statistics_are_of_the_corrected_values():
    data = b"".join(message([a + k for a in AIR], TMP, 2, 12, member=k + 1) for k in range(3)) + OROGRAPHY
    reader = gta.open(data).where(variable="2t").with_locations(STATIONS, height="elevation")
    for source in (reader, reader.to_table()):
        got = gta.ensemble_statistics(source, statistics=["mean", "min", "max"])
        for name, shift in (("min", 0), ("mean", 1), ("max", 2)):
            assert got[name].to_pylist() == pytest.approx([x + shift for x in expected()], abs=2e-3)
        assert got["height_difference"].to_pylist() == pytest.approx([50 - GROUND[6], 2000 - GROUND[13]], abs=2e-3)
        assert "uncorrected_value" not in got.column_names  # that of one member


def test_no_height_is_an_error_and_not_an_uncorrected_value(gfs):
    with pytest.raises(ValueError, match="no such column"):
        GribReader(gfs).with_locations(STATIONS, height="height")
    for bad in (None, float("nan")):
        lacking = STATIONS.set_column(3, "elevation", pa.array([50.0, bad, 0.0]))
        with pytest.raises(ValueError, match="row 2 of the locations has no height"):
            GribReader(gfs).with_locations(lacking, height="elevation")
    with pytest.raises(ValueError, match="does not hold numbers"):
        GribReader(gfs).with_locations(STATIONS, height="name")
    reader = gta.open(AIR_12)
    with pytest.raises(ValueError, match="give model_height="):
        reader.with_locations(STATIONS, height="elevation")
    assert reader._locations is None and reader._height is None
    with pytest.raises(ValueError, match="no height of the model's ground"):
        GribReader(gfs).with_locations(STATIONS, height="elevation", model_height=gta.open(AIR_12 + DEW))
    with pytest.raises(ValueError, match="not a height"):
        GribReader(gfs).with_locations(STATIONS, height="elevation", model_height=gta.open(AIR_12))


def test_the_height_must_be_of_the_same_grid(gfs):
    shifted = message(GROUND, HGT, lons=[x + 0.25 for x in LONS])
    coarser = message(GROUND[:12], HGT, lons=[5.0, 7.0, 9.0])
    for other in (shifted, coarser):
        reader = gta.open(AIR_12).with_locations(STATIONS, height="elevation", model_height=gta.open(other))
        with pytest.raises(ValueError, match="no height for the grid of 2t"):
            reader.to_table()
    both = gta.open(AIR_12).with_locations(STATIONS, height="elevation", model_height=gta.open(shifted + OROGRAPHY))
    assert column(both.to_table(), "value") == pytest.approx(expected(), abs=2e-3)


def test_heights_of_two_models_are_not_mixed_up():
    other = message([h + 300 for h in GROUND], HGT, step=3)
    with pytest.raises(ValueError, match="several heights for the same grid, up to 300 m"):
        gta.open(AIR_12 + OROGRAPHY + other).with_locations(STATIONS, height="elevation")
    again = gta.open(AIR_12 + OROGRAPHY + message(GROUND, HGT, step=3))  # as every GFS file has it
    assert column(again.with_locations(STATIONS, height="elevation").to_table(), "value") == pytest.approx(expected(), abs=2e-3)


def test_a_masked_height_is_an_error():
    data = AIR_12 + message(GROUND, HGT, mask={6})
    with pytest.raises(ValueError, match=r"missing \(masked\) at 1 row"):
        gta.open(data).with_locations(STATIONS, height="elevation").to_table()
    data = message(AIR, TMP, 2, 12, mask={6}) + OROGRAPHY
    table = gta.open(data).with_locations(STATIONS, height="elevation").to_table()
    assert column(table, "value") == [None, pytest.approx(expected()[1], abs=2e-3)]


def test_arguments(gfs):
    reader = GribReader(gfs)
    for wrong in ({"model_height": gfs}, {"lapse_rate": 5}):
        with pytest.raises(ValueError, match="need height="):
            reader.with_locations(STATIONS, **wrong)
    with pytest.raises(ValueError, match="nearest='valid'"):
        reader.with_locations(STATIONS, height="elevation", nearest="valid")
    with pytest.raises(ValueError, match="lapse_rate"):
        reader.with_locations(STATIONS, height="elevation", lapse_rate=float("nan"))
    with pytest.raises(TypeError, match="path, a URL or a reader"):
        reader.with_locations(STATIONS, height="elevation", model_height=5)
    with pytest.raises(ValueError, match="locations or shapes of its own"):
        reader.with_locations(STATIONS, height="elevation", model_height=GribReader(gfs).with_locations(STATIONS))
    with pytest.raises(ValueError, match="already have one"):
        reader.with_locations(STATIONS.append_column("height_difference", pa.array([1, 2, 3])), height="elevation")


def test_every_way_to_read_gives_the_same(gfs, tmp_path):
    reader = GribReader(gfs).with_locations(STATIONS, height="elevation")
    table = reader.to_table()
    parts = list(reader.map(lambda m: m.get_data_with_locations(), max_workers=3))
    assert [v for part in parts for v in part["value"].to_pylist()] == table["value"].to_pylist()
    reader.to_parquet(tmp_path / "out")
    import pyarrow.parquet as pq

    written = pq.read_table(tmp_path / "out")
    for name in ("value", "uncorrected_value", "height_difference"):
        assert sorted(written[name].to_pylist(), key=str) == sorted(table[name].to_pylist(), key=str)
    nothing = GribReader(gfs).where(variable="tp").with_locations(STATIONS, height="elevation").to_table()
    assert nothing.num_rows == 0 and nothing.column_names == table.column_names


def test_scan(gfs):
    pl = pytest.importorskip("polars")
    pytest.importorskip("polars.io.plugins")
    table = GribReader(gfs).with_locations(STATIONS, height="elevation").to_table()
    frame = gta.scan_grib([str(gfs)], configure=lambda r: r.with_locations(STATIONS, height="elevation"))
    got = frame.filter(pl.col("shortName") == "2t").select("value", "height_difference").collect()
    assert got["value"].to_list() == column(table, "value")
    assert got["height_difference"].to_list() == column(table, "height_difference")


def test_derived_fields(tmp_path):
    """The mean of a window, from the files of its steps: of the corrected values, and of those as forecast."""
    for step in (0, 6, 12):  # only the last has the height of the model
        data = message([a + step for a in AIR], TMP, 2, step)
        (tmp_path / f"gfs.f{step:03}").write_bytes(data + (OROGRAPHY if step == 12 else b""))
    reader = GribReader(tmp_path / "gfs.f012").with_locations(STATIONS, height="elevation")
    reader = reader.with_derived(gta.averaged("2t", interval=12), original="drop").where(variable="avg_2t")
    row = reader.to_table()
    mean = 6.0  # of 0, 6 and 12, linear between them
    assert row["value"].to_pylist() == pytest.approx([x + mean for x in expected()], abs=2e-3)
    assert row["uncorrected_value"].to_pylist() == pytest.approx([AIR[p] + mean for p in POINTS], abs=2e-3)
    (field,) = reader
    assert field.get_data_with_locations()["uncorrected_value"].to_pylist() == row["uncorrected_value"].to_pylist()


def test_parquet_export(gfs, tmp_path):
    """A whole grid written to Parquet has the height of the model too."""
    path = tmp_path / "grid.parquet"
    import pyarrow.parquet as pq

    pq.write_table(GribReader(gfs).to_table(names="v1"), path)
    reader = gta.open_table(path).where(variable="2t").with_locations(STATIONS, height="elevation")
    table = reader.to_table()
    assert column(table, "value") == pytest.approx(expected(), abs=2e-3)
    assert column(table, "uncorrected_value") == pytest.approx([AIR[p] for p in POINTS], abs=1e-3)
    # the same grid described in another way
    reader = GribReader(gfs).with_locations(STATIONS, height="elevation", model_height=gta.open_table(path))
    assert column(reader.to_table(), "value") == pytest.approx(expected(), abs=2e-3)
    reader = GribReader(gfs).with_locations(STATIONS, height="elevation", model_height=gta.open_table(path), interpolate="bilinear")
    with pytest.raises(ValueError, match="no height for the grid"):  # the other corners can't be checked
        reader.to_table()


@pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")
def test_zarr(tmp_path):
    root = tmp_path / "era5.zarr"
    root.mkdir()
    (root / ".zgroup").write_text(json.dumps({"zarr_format": 2}))

    def array(name, shape, data, dims, **attrs):
        (root / name).mkdir()
        about = {"shape": shape, "chunks": shape, "dtype": "<f8", "fill_value": "NaN", "order": "C", "filters": None,
                 "dimension_separator": ".", "compressor": None, "zarr_format": 2}  # fmt: skip
        (root / name / ".zarray").write_text(json.dumps(about))
        (root / name / ".zattrs").write_text(json.dumps({**attrs, "_ARRAY_DIMENSIONS": dims}))
        (root / name / ".".join("0" * len(shape))).write_bytes(struct.pack(f"<{len(data)}d", *data))

    array("latitude", [4], LATS, ["latitude"], units="degrees_north", standard_name="latitude")
    array("longitude", [5], LONS, ["longitude"], units="degrees_east", standard_name="longitude")
    array("time", [2], [0.0, 1.0], ["time"], units="hours since 2026-01-01", standard_name="time")
    array("t2m", [2, 4, 5], AIR + [a + 1 for a in AIR], ["time", "latitude", "longitude"], units="K")
    array("z", [4, 5], [h * 9.80665 for h in GROUND], ["latitude", "longitude"], units="m**2 s**-2")
    want = pytest.approx([*expected(), *(x + 1 for x in expected())], abs=1e-9)
    table = gta.open(root).where(variable="t2m").with_locations(STATIONS, height="elevation").to_table()
    assert table["value"].to_pylist() == want
    table = gta.open(root).extract_points(STATIONS, "t2m", height="elevation")
    assert table["value"].to_pylist() == want
    table = gta.open(root).extract_points(STATIONS, "t2m", height="elevation", model_height=gta.open(OROGRAPHY))
    assert table["value"].to_pylist() == pytest.approx(want.expected, abs=1e-4)


def test_command(gfs, tmp_path, capsys):
    stations = tmp_path / "stations.csv"
    stations.write_text("name,lat,lon,elevation\nvalley,47.1,6.1,50\n")
    command = ["points", str(gfs), "--locations", str(stations), "--where", "variable=2t", "-f", "json"]
    assert cli.main([*command, "--height", "elevation"]) == 0
    (row,) = json.loads(capsys.readouterr().out)
    assert row["value"] == pytest.approx(expected()[0], abs=2e-3)
    alone = tmp_path / "air.grib2"
    alone.write_bytes(AIR_12)
    command[1] = str(alone)
    assert cli.main([*command, "--height", "elevation"]) == 2
    assert "model_height" in capsys.readouterr().err
    assert cli.main([*command, "--height", "elevation", "--model-height", str(gfs), "--lapse-rate", "5"]) == 0
    (row,) = json.loads(capsys.readouterr().out)
    assert row["value"] == pytest.approx(expected(5)[0], abs=2e-3)
    assert cli.main([*command, "--height", "elevation", "--model-height", str(Path("no_such_file.grib2"))]) == 3
    assert "no_such_file" in capsys.readouterr().err


def test_gfs_index_rows():
    from gribtoarrow._height_correction import _index_row

    assert _index_row({"variable": "HGT", "level": "surface"}) and not _index_row({"variable": "HGT", "level": "500 mb"})
    assert _index_row({"param": "z", "levtype": "sfc"}) and not _index_row({"param": "z", "levtype": "pl"})
