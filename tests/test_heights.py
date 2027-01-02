"""Heights of locations, from map files made here and served on 127.0.0.1."""

import csv
import io

import polars as pl
import pyarrow as pa
import pytest
from rangeserver import RangeServer

import gribtoarrow as gta
from gribtoarrow import GribReader, _heights, _remote, cli

pytest.importorskip("rasterio")
np = pytest.importorskip("numpy")

SIZE = 120  # pixels for a degree (the map has 1200)


def name_of(south, west):
    return (
        f"Copernicus_DSM_COG_30_{'N' if south >= 0 else 'S'}{abs(south):02}_00_"
        f"{'E' if west >= 0 else 'W'}{abs(west):03}_00_DEM"
    )


def map_file(south, west, base):
    """As those of the map: half a pixel off the degrees. The height of a pixel is base + row + column / 1000."""
    from rasterio.io import MemoryFile
    from rasterio.transform import from_origin

    heights = base + np.arange(SIZE)[:, None] + np.arange(SIZE)[None, :] / 1000
    step = 1 / SIZE
    transform = from_origin(west - step / 2, south + 1 + step / 2, step, step)
    with MemoryFile() as memory:
        with memory.open(
            driver="GTiff", width=SIZE, height=SIZE, count=1, dtype="float32", crs="EPSG:4326", transform=transform
        ) as dataset:
            dataset.write(heights.astype("float32"), 1)
        return memory.read()


TILES = {(51, -1): 1000, (46, 7): 2000, (46, 8): 3000, (-1, -1): 4000, (0, 0): 5000, (0, -180): 6000, (0, 179): 7000}


@pytest.fixture(scope="module")
def files():
    found = {f"/{name_of(*k)}/{name_of(*k)}.tif": map_file(*k, base) for k, base in TILES.items()}
    found["/tileList.txt"] = "\r\n".join(name_of(*k) for k in TILES).encode()
    return found


@pytest.fixture
def server(files, monkeypatch, tmp_path):
    monkeypatch.setattr(_heights, "_default_map_dir", lambda: tmp_path / "map")
    monkeypatch.setattr(_remote.time, "sleep", lambda seconds: None)
    with RangeServer(dict(files)) as running:
        monkeypatch.setattr(_heights, "_BUCKET", running.base)
        yield running


def points(*pairs, **columns):
    return pa.table({"lat": [float(a) for a, _ in pairs], "lon": [float(b) for _, b in pairs], **columns})


def heights(table, **options):
    return gta.add_heights(table, **options)["elevation"].to_pylist()


def test_the_pixel_of_each_point(server):
    # the middle of pixel (row 30, column 60): latitude 47 - 30 / 120, longitude 7 + 60 / 120
    assert heights(points((46.75, 7.5), (46.75, 367.5), (46.75, 8.5))) == [2030.1, 2030.1, 3030.1]


@pytest.mark.parametrize(
    "lat, lon, expected",
    [
        (46.0, 7.0, 2119.0),  # the pixel of a whole degree is in the file to the south: the nearest in this one
        (46.9999, 7.9999, 2000.1),
        (-0.5, -0.5, 4060.1),
        (0.5, 0.0, 5060.0),
        (0.5, 180.0, 6060.0),
        (0.5, -180.0, 6060.0),
        (0.5, 179.999, 7060.1),
    ],
)
def test_edges_are_never_0(server, lat, lon, expected):
    assert heights(points((lat, lon))) == [pytest.approx(expected, abs=0.06)]


def test_the_sea_is_0_and_a_failure_is_not(server, files):
    assert heights(points((30.5, -40.5), (46.75, 7.5), (90, 0))) == [0.0, 2030.1, 0.0]
    name = name_of(46, 8)
    del server.files[f"/{name}/{name}.tif"]  # in the list, but the server does not have it
    with pytest.raises(OSError, match="could not be downloaded.*404"):
        heights(points((46.75, 8.5)))
    server.files[f"/{name}/{name}.tif"] = b"<html>busy</html>"
    with pytest.raises(OSError, match="not a TIFF"):
        heights(points((46.75, 8.5)))
    server.files[f"/{name}/{name}.tif"] = files[f"/{name}/{name}.tif"]
    assert heights(points((46.75, 8.5))) == [3030.1]  # nothing bad was kept


def test_the_list_must_be_one(server):
    server.files["/tileList.txt"] = b"<html>maintenance</html>"
    with pytest.raises(OSError, match="not the list"):
        heights(points((30.5, -40.5)))


def test_files_are_downloaded_once(server, tmp_path):
    table = points((46.75, 7.5), (46.25, 7.25), (46.75, 8.5))
    first = heights(table)
    asked = [path for path, _ in server.requests]
    assert len(asked) == 3  # the list and two files
    assert heights(table) == first and heights(table, offline=True) == first
    assert len(server.requests) == 3
    assert not list((tmp_path / "map").glob("*.part"))


def test_offline(server, files, tmp_path):
    own = tmp_path / "own"
    own.mkdir()
    name = name_of(46, 7)
    (own / f"{name}.tif").write_bytes(files[f"/{name}/{name}.tif"])
    assert heights(points((46.75, 7.5)), map_dir=own, offline=True) == [2030.1]
    with pytest.raises(FileNotFoundError, match=name_of(46, 8)):
        heights(points((46.75, 7.5), (46.75, 8.5)), map_dir=own, offline=True)
    with pytest.raises(FileNotFoundError, match="tileList.txt"):  # not known to be the sea
        heights(points((30.5, -40.5)), map_dir=own, offline=True)
    (own / "tileList.txt").write_bytes(files["/tileList.txt"])
    assert heights(points((30.5, -40.5)), map_dir=own, offline=True) == [0.0]
    assert server.requests == []


def test_known_heights_are_kept(server):
    table = points((46.75, 7.5), (46.75, 7.5), (46.75, 7.5), elevation=[1, None, 0], name=["a", "b", "c"])
    got = gta.add_heights(table)
    assert got["elevation"].to_pylist() == [1.0, 2030.1, 0.0]
    assert got.column_names == ["lat", "lon", "elevation", "name"]
    complete = points((99, 0), elevation=[5.0])  # nothing to look up: not even the location matters
    requests = len(server.requests)
    assert heights(complete) == [5.0] and len(server.requests) == requests
    assert gta.add_heights(table, column="height").column_names[-1] == "height"


@pytest.mark.parametrize("bad", [(91, 0), (float("nan"), 0), (0, float("inf"))])
def test_a_bad_location_is_named(server, bad):
    with pytest.raises(ValueError, match="row 2 has no valid location"):
        heights(points((46.75, 7.5), bad))


def test_other_errors(server):
    with pytest.raises(ValueError, match="does not hold numbers"):
        heights(points((46.75, 7.5), elevation=["high"]))
    with pytest.raises(ValueError, match="coordinates"):
        gta.add_heights(points((46.75, 7.5)), column="lat")
    with pytest.raises(gta.InvalidSchemaException):
        gta.add_heights(pa.table({"lat": [1.0]}))
    assert gta.add_heights(points()).num_rows == 0


def test_dataframes_and_use_as_locations(server):
    stations = gta.add_heights(pl.DataFrame({"name": ["Oxford"], "lat": [51.75], "lon": [-0.5]}))
    from pathlib import Path

    table = GribReader(Path(__file__).parent / "ecmwfaifs0h.grib").with_locations(stations).to_table()
    assert table["elevation"].to_pylist() == [1030.1] and table["name"].to_pylist() == ["Oxford"]


# the command ---------------------------------------------------------------------------------------------------------

CSV = 'id,name,lat,lon,elevation\n00123,"Sion, VS",46.750,7.50,\n00456,Known,46.75,7.5,12.50\n00789,Sea,30.5,-40.5,NA\n'


def test_command_keeps_the_text_of_the_file(server, tmp_path, capsys):
    source, out = tmp_path / "in.csv", tmp_path / "out.csv"
    source.write_text("\ufeff" + CSV, encoding="utf-8")
    assert cli.main(["heights", str(source), "-o", str(out)]) == 0
    assert out.read_text() == (
        'id,name,lat,lon,elevation\n00123,"Sion, VS",46.750,7.50,2030.1\n00456,Known,46.75,7.5,12.50\n00789,Sea,30.5,-40.5,0.0\n'
    )
    captured = capsys.readouterr()
    assert captured.out == ""
    for part in ("downloading 1 file", "1 location(s) where the map has no land", "looked up 2", "produced using Copernicus"):
        assert part in captured.err
    assert cli.main(["heights", str(out), "--offline"]) == 0  # complete: nothing to do, nothing to say
    captured = capsys.readouterr()
    assert captured.out == out.read_text() and captured.err == ""


def test_command_formats_and_new_column(server, tmp_path, capsys):
    source = tmp_path / "in.csv"
    source.write_text("lat,lon\n46.75,7.5\n\n46.75,8.5\n")
    assert cli.main(["heights", str(source), "--column", "height"]) == 0
    rows = list(csv.DictReader(io.StringIO(capsys.readouterr().out)))
    assert [row["height"] for row in rows] == ["2030.1", "3030.1"]
    assert cli.main(["heights", str(source), "-o", str(tmp_path / "out.parquet")]) == 0
    assert pl.read_parquet(tmp_path / "out.parquet")["elevation"].to_list() == [2030.1, 3030.1]


def test_command_errors_write_nothing(server, tmp_path, capsys):
    source, out = tmp_path / "in.csv", tmp_path / "out.csv"
    source.write_text("lat,lon\n46.75,7.5\n")
    assert cli.main(["heights", str(source), "-o", str(out), "--offline"]) == 3
    assert "are not in" in capsys.readouterr().err
    server.files.clear()
    assert cli.main(["heights", str(source), "-o", str(out)]) == 1
    source.write_text("lat,lon\n95,7.5\n")
    assert cli.main(["heights", str(source), "-o", str(out)]) == 3
    assert "row 1" in capsys.readouterr().err
    assert cli.main(["heights", str(tmp_path / "none.csv")]) == 3
    assert not out.exists()


def test_without_rasterio(monkeypatch):
    import builtins

    real = builtins.__import__

    def without(name, *args, **kwargs):
        if name == "rasterio":
            raise ImportError(name)
        return real(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", without)
    with pytest.raises(ImportError, match=r"gribtoarrow\[geotiff\]"):
        gta.add_heights(points((1, 1)))
