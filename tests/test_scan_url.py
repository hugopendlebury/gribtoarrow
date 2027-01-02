"""`scan_grib` and `grib_dataset` on URLs: the rows are those of the file, and only the headers and the messages a query
needs are downloaded."""

from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pytest
from rangeserver import RangeServer, make_idx, message_ranges

import gribtoarrow as gta
from gribtoarrow import GribReader, _headers, _remote, _scan

pytest.importorskip("polars.io.plugins")
HERE = Path(__file__).parent
MULTI = HERE / "multi_version_multi_grids.grib"  # 12 messages, GRIB1 and GRIB2, several grids
MASKED = HERE / "windows_masked.grib2"
LAMBERT = HERE / "lambert_small.grib2"
LOCATIONS = pa.table({"lat": [59.9, 58.2, 58.9], "lon": [10.7, 8.0, 5.7], "name": ["a", "b", "c"]})
# files of messages without bytes between them
FILES = [
    p
    for p in sorted(HERE.glob("*.gr*b*"))
    if p.suffix != ".bz2" and p.stat().st_size < 20_000_000 and p.read_bytes()[:4] == b"GRIB"
]


@pytest.fixture(autouse=True)
def quick_retries(monkeypatch):
    monkeypatch.setattr(_remote.time, "sleep", lambda seconds: None)


def serve(*paths, index=True, **options):
    files = {}
    for path in paths:
        files[f"/{path.name}"] = path.read_bytes()
        if index:
            files[f"/{path.name}.idx"] = make_idx(path).encode()
    return RangeServer(files, **options)


def plain(table):
    return table.cast(pa.schema([pa.field(f.name, _scan._plain(f.type)) for f in table.schema]))


def same(got, expected):
    got, expected = (pl.from_arrow(plain(t)) if isinstance(t, pa.Table) else t for t in (got, expected))
    assert got.schema == expected.schema
    assert got.equals(expected, null_equal=True)


def sizes(server, path):
    """The lengths of the ranges requested."""
    spans = [h.removeprefix("bytes=").split("-") for h in server.ranged(path)]
    return [int(end) - int(start) + 1 for start, end in spans]


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_the_headers_tell_what_the_file_does(path):
    """Every kind of header: the index of the URL is the index of the file."""
    try:
        idx = make_idx(path)
    except AssertionError:
        pytest.skip("bytes between the messages")
    options = {"identity_columns": True, "variable_names": "eccodes"}
    with RangeServer({"/f": path.read_bytes(), "/f.idx": idx.encode()}) as server:
        remote = gta.grib_dataset(server.base + "/f", **options)._scan
        local = gta.grib_dataset(path, **options)._scan
        got, expected = remote.index(remote.files[0]), local.index(local.files[0])
        assert got.table.equals(expected.table)
        assert (got.offsets, got.ids, got.points) == (expected.offsets, expected.ids, expected.points)


CONFIGURATIONS = {
    "grid": lambda r: r,
    "where": lambda r: r.where(variable=["10u", "2t"]),
    "raw_where": lambda r: r.where(typeOfLevel="heightAboveGround"),
    "locations": lambda r: r.with_locations(LOCATIONS),
    "neighbours": lambda r: r.with_locations(LOCATIONS, neighbours=3),
}


@pytest.mark.parametrize("configuration", CONFIGURATIONS)
def test_the_rows_are_those_of_the_file(configuration):
    configure = CONFIGURATIONS[configuration]
    expected = configure(GribReader(MULTI)).to_table(identity_columns=True)
    options = {"configure": configure, "identity_columns": True}
    with serve(MULTI, keep_alive=True) as server:
        url = f"{server.base}/{MULTI.name}"
        same(gta.scan_grib(url, **options).collect(), expected)
        dataset = gta.grib_dataset(url, **options)
        same(dataset.to_table(), expected)
        wanted = pc.field("message_id") >= 6
        same(dataset.to_table(filter=wanted), plain(expected).filter(wanted))
    assert url in repr(dataset)


def test_missing_points():
    with serve(MASKED) as server:
        same(gta.scan_grib(f"{server.base}/{MASKED.name}").collect(), GribReader(MASKED).to_table())


def test_a_query_downloads_the_messages_it_needs():
    lengths = [length for _, length in message_ranges(MULTI.read_bytes())]
    path = f"/{MULTI.name}"
    with serve(MULTI, keep_alive=True) as server:
        frame = gta.scan_grib(server.base + path)
        assert server.requests == []  # not before the first query
        names = frame.select("shortName", "level").unique().collect()
        assert names.height > 0
        assert frame.select(pl.len()).collect().item() == GribReader(MULTI).to_table().num_rows
        assert sizes(server, path) == [min(_headers.HEAD, length) for length in lengths]  # once, for both
        server.requests.clear()
        frame.filter(pl.col("message_id").is_in([3, 7]), pl.col("Values") > 0).collect()
        assert sorted(sizes(server, path)) == sorted([lengths[3], lengths[7]])
        assert [p for p, _ in server.requests] == [path, path]  # the index is read once as well
        server.requests.clear()
        assert frame.filter(pl.col("shortName") == "nope").collect().height == 0
        assert server.requests == []


def test_connections_are_used_again_and_closed(tmp_path):
    with serve(HERE / "norway.grb", keep_alive=True) as server:
        dataset = gta.grib_dataset(f"{server.base}/norway.grb")
        assert dataset.count_rows() == gta.grib_dataset(HERE / "norway.grb").count_rows()
        assert len(server.requests) > 510 and server.connections <= _scan._HEADER_REQUESTS + 4
        assert not any(dataset._scan._client._idle.values())


def test_several_urls_and_files():
    with serve(MULTI, LAMBERT) as server:
        urls = [f"{server.base}/{p.name}" for p in (MULTI, LAMBERT)]
        frame = gta.scan_grib([*urls, LAMBERT], include_file_paths="file")
        expected = pl.concat([pl.from_arrow(plain(GribReader(p).to_table())) for p in (MULTI, LAMBERT, LAMBERT)])
        got = frame.collect()
        same(got.drop("file"), expected)
        assert got["file"].unique(maintain_order=True).to_list() == [*urls, str(LAMBERT)]
        server.requests.clear()
        fresh = gta.scan_grib(urls, include_file_paths="file")
        fresh.filter(pl.col("file") == urls[1]).collect()
        assert {path.removesuffix(".idx") for path, _ in server.requests} == {f"/{LAMBERT.name}"}
        # a local file first
        one = pl.from_arrow(plain(GribReader(LAMBERT).to_table()))
        same(gta.scan_grib([LAMBERT, urls[1]]).collect(), pl.concat([one, one]))


def test_duckdb():
    duckdb = pytest.importorskip("duckdb")
    with serve(MULTI) as server:
        con = duckdb.connect()
        con.register("lazy", gta.grib_dataset(f"{server.base}/{MULTI.name}"))
        con.register("eager", plain(GribReader(MULTI).to_table()))
        query = "select count(*), sum(Values) from {} where message_id = 4 and Latitudes > 0"
        assert con.execute(query.format("lazy")).fetchone() == pytest.approx(con.execute(query.format("eager")).fetchone())


def test_an_ecmwf_index_in_any_order():
    data = MULTI.read_bytes()
    lines = [f'{{"param": "x", "_offset": {o}, "_length": {n}}}' for o, n in reversed(message_ranges(data))]
    with RangeServer({"/a.grib2": data, "/a.index": "\n".join(lines).encode()}) as server:
        same(gta.scan_grib(server.base + "/a.grib2").collect(), GribReader(MULTI).to_table())


def test_a_long_header(monkeypatch):
    monkeypatch.setattr(_headers, "HEAD", 20)
    with serve(MULTI) as server:
        same(gta.scan_grib(f"{server.base}/{MULTI.name}").collect(), GribReader(MULTI).to_table())


def test_a_busy_server():
    with serve(LAMBERT, fail_first=5) as server:
        same(gta.scan_grib(f"{server.base}/{LAMBERT.name}").collect(), GribReader(LAMBERT).to_table())
    with serve(LAMBERT, fail_first=1000) as server, pytest.raises(OSError, match="503"):
        gta.grib_dataset(f"{server.base}/{LAMBERT.name}").count_rows()


def test_a_redirect():
    with serve(LAMBERT, keep_alive=True) as server:
        server.redirects = {"/there": f"/{LAMBERT.name}", "/there.idx": f"/{LAMBERT.name}.idx"}
        same(gta.scan_grib(server.base + "/there").collect(), GribReader(LAMBERT).to_table())


def test_a_replaced_file():
    path = f"/{MULTI.name}"
    with serve(MULTI) as server:
        dataset = gta.grib_dataset(server.base + path)
        dataset.count_rows()
        data = bytearray(server.files[path])
        offset, length = message_ranges(bytes(data))[6]  # GRIB2: another step, with the same length
        data[offset + 16 + 12] ^= 1  # the year of the reference time
        server.files[path] = bytes(data)
        with pytest.raises(RuntimeError, match="was changed"):
            dataset.to_table(filter=pc.field("message_id") == 6)


def test_an_index_of_another_file():
    with RangeServer({"/a": MULTI.read_bytes(), "/a.idx": b"1:0:d=2024:T:s:anl:\n2:50:d=2024:T:s:anl:\n"}) as server:
        with pytest.raises(OSError, match="cut short|no GRIB message"):
            gta.grib_dataset(server.base + "/a").count_rows()


def test_errors():
    with serve(MULTI, index=False) as server:
        with pytest.raises(FileNotFoundError, match="Unable to find an index"):
            gta.grib_dataset(f"{server.base}/{MULTI.name}").count_rows()
    with serve(MULTI, honour_ranges=False) as server, pytest.raises(OSError, match="206"):
        gta.grib_dataset(f"{server.base}/{MULTI.name}").count_rows()
    with pytest.raises(ValueError, match="list of URLs"):
        gta.scan_grib("https://example.com/gfs.f*")
    for key in ("max", "average", "bitmapPresent", "totalLength"):
        with pytest.raises(ValueError, match="needs the data"):
            gta.scan_grib("https://example.com/gfs", configure=lambda r, key=key: r.where(**{key: 1}))
    with pytest.raises(ValueError, match="with_derived"):
        gta.scan_grib("https://example.com/gfs", configure=lambda r: r.with_derived(gta.deaccumulated("tp")))
    with pytest.raises(ValueError, match="pass a path"):
        gta.scan_grib("file:///tmp/gfs.grib2")
