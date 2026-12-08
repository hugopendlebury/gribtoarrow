"""Partial reads of Zarr (T2.7 blosc block ranges, T2.9 v3 sharding): values bit-identical to reading whole chunks, the
bytes and requests counted through ``store.stats``, ``extract_points``, thread safety, HTTP range requests, and an ARCO
ERA5 sample (network)."""

import random

import pyarrow as pa
import pytest
from rangeserver import RangeServer
from test_zarr_reader import STORES, expected_bin, open_store, same_bits, served_files

from gribtoarrow import _core
from gribtoarrow._stores import HttpStore, LocalStore
from gribtoarrow._zarr import ZarrReader

pytestmark = pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")

#: stores whose arrays can be read partially (blosc), plus ones which cannot (zstd, uncompressed) as a control
PARTIAL = ["era5_like_v2", "era5_blocks_v2", "sharded_v3", "sharded_blocks_v3", "packed_int16_v2"]
OTHERS = ["pm180_v3", "wb2_like_lonlat_v2", "curvilinear_v2"]
THRESHOLDS = [0.0, 0.5, 1.0]


def locations_for(reader, count, seed=7):
    """``count`` random points near the grid points of the first variable (so most are inside the domain)."""
    rng = random.Random(seed)
    grid = reader._vars[0].grid
    lat, lon = grid.lat.to_pylist(), grid.lon.to_pylist()
    rows = [rng.randrange(grid.size) for _ in range(count)]
    return pa.table(
        {
            "lat": [min(90.0, max(-90.0, lat[r] + rng.uniform(-0.004, 0.004))) for r in rows],
            "lon": [lon[r] + rng.uniform(-0.004, 0.004) for r in rows],
            "name": [f"p{i}" for i in range(count)],
        }
    )


def reference_values(reader, locations):
    """The ``value`` column by the whole-field path (``get_data``'s decode, then ``take``): independent of the planner."""
    reader.with_locations(locations)
    chunks = []
    for field in reader:
        located = reader._located(field._var)
        if len(located.hits.index):
            chunks.append(field._values().take(located.hits.index))
    return pa.chunked_array(chunks, type=pa.float64())


def whole_files(stem):
    return {p: p.stat().st_size for p in (STORES / f"{stem}.zarr").rglob("*") if p.is_file()}


# ---------------------------------------------------------------------------------------------------------------------
# bit identity
# ---------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("stem", [*PARTIAL, *OTHERS])
@pytest.mark.parametrize("count", [1, 3, 150])
@pytest.mark.parametrize("threshold", THRESHOLDS)
def test_partial_values_are_bit_identical_to_whole_chunks(stem, count, threshold):
    probe = open_store(stem)
    locations = locations_for(probe, count)
    want = reference_values(open_store(stem), locations)
    reader = open_store(stem, partial_threshold=threshold)
    got = reader.with_locations(locations).to_table(max_workers=1)
    assert got.column("value").combine_chunks().equals(want.combine_chunks())
    assert got.num_rows == len(want) > 0


@pytest.mark.parametrize("stem", PARTIAL)
def test_partial_matches_expected_values_from_xarray(stem):
    reader = open_store(stem, partial_threshold=1.0)
    locations = locations_for(reader, 40, seed=3)
    table = reader.with_locations(locations).to_table(max_workers=1)
    # the nearest grid point of each row -> the xarray decoded value at that point of that variable and time
    fields = list(reader)
    variables = {f.path for f in fields}
    assert variables
    rows = 0
    for f in fields:
        located = reader._located(f._var)
        want = expected_bin(stem, f.path)
        size = f._var.grid.size
        ordinal = f._var.ordinal(f._index) - f._var.offset
        base = ordinal * size
        picked = [want[base + i] for i in located.hits.index.to_pylist()]
        chunk = table.slice(rows, len(picked)).column("value")
        assert same_bits(chunk, picked)
        rows += len(picked)
    assert rows == table.num_rows


def test_thresholds_give_the_same_table():
    tables = []
    for threshold in THRESHOLDS:
        reader = open_store("era5_blocks_v2", partial_threshold=threshold)
        locations = locations_for(reader, 25)
        tables.append(reader.with_locations(locations).to_table(max_workers=1))
    assert tables[0].equals(tables[1]) and tables[1].equals(tables[2])


def test_invalid_threshold():
    with pytest.raises(ValueError, match="partial_threshold"):
        ZarrReader(STORES / "era5_blocks_v2.zarr", partial_threshold=1.5)


# ---------------------------------------------------------------------------------------------------------------------
# bytes and requests (T2.7)
# ---------------------------------------------------------------------------------------------------------------------


def one_point():
    return pa.table({"lat": [47.0], "lon": [123.0]})


def test_one_point_reads_less_than_the_chunk():
    sizes = whole_files("era5_blocks_v2")
    chunk = sizes[STORES / "era5_blocks_v2.zarr" / "temperature" / "0.0.0.0"]
    reader = open_store("era5_blocks_v2")
    level = reader._level_values(reader._vars[1])[0]
    reader.store.stats.reset()
    table = reader.extract_points(one_point(), variables="temperature", valid_time=reader._vars[1].coords[0].value(0), level=level)
    assert table.num_rows == 1
    stats = reader.store.stats
    assert stats.requests == 2  # one header probe + one block range
    assert stats.bytes < chunk / 2, (stats.bytes, chunk)
    # the same through the ordinary iteration
    ref = open_store("era5_blocks_v2", partial_threshold=0)
    ref.store.stats.reset()
    ref.extract_points(one_point(), variables="temperature", valid_time=reader._vars[1].coords[0].value(0), level=level)
    assert ref.store.stats.requests == 1
    assert ref.store.stats.bytes == chunk
    assert stats.bytes < ref.store.stats.bytes / 2


def test_threshold_zero_never_reads_partially_one_forces_it():
    sizes = whole_files("era5_blocks_v2")
    chunk = sizes[STORES / "era5_blocks_v2.zarr" / "2m_temperature" / "0.0.0"]
    many = locations_for(open_store("era5_blocks_v2"), 200)
    for threshold, expect_whole in ((0.0, True), (1.0, False)):
        reader = open_store("era5_blocks_v2", partial_threshold=threshold)
        reader.store.stats.reset()
        reader.extract_points(many, variables="2m_temperature", valid_time=reader._vars[0].coords[0].value(0))
        if expect_whole:
            assert reader.store.stats.bytes == chunk and reader.store.stats.requests == 1
        else:  # all the blocks, but through the probe and the block ranges
            assert reader.store.stats.requests == 2


def test_fallback_to_whole_chunk_when_many_blocks_are_needed():
    chunk = whole_files("era5_blocks_v2")[STORES / "era5_blocks_v2.zarr" / "2m_temperature" / "0.0.0"]
    many = locations_for(open_store("era5_blocks_v2"), 200)  # touches every one of the 6 blocks
    reader = open_store("era5_blocks_v2", partial_threshold=0.5)
    when = reader._vars[0].coords[0].value(0)
    reader.store.stats.reset()
    reader.extract_points(many, variables="2m_temperature", valid_time=when)
    stats = reader.store.stats
    assert stats.requests == 2  # probe, then the whole chunk
    assert chunk <= stats.bytes <= chunk + 2048
    assert reader.cache_info()["entries"] == 0  # a point read keeps no decoded chunk: only the items were decoded
    # a repeat fetches the chunk again, but the header is known: no probe
    reader.store.stats.reset()
    again = reader.extract_points(many, variables="2m_temperature", valid_time=when)
    assert reader.store.stats.requests == 1 and reader.store.stats.bytes == chunk
    assert again.num_rows > 0


def test_header_cache_saves_the_probe_on_repeat():
    reader = open_store("era5_blocks_v2")
    when = reader._vars[0].coords[0].value(0)
    reader.store.stats.reset()
    first = reader.extract_points(one_point(), variables="2m_temperature", valid_time=when)
    a = (reader.store.stats.requests, reader.store.stats.bytes)
    reader.store.stats.reset()
    second = reader.extract_points(one_point(), variables="2m_temperature", valid_time=when)
    b = (reader.store.stats.requests, reader.store.stats.bytes)
    assert first.equals(second)
    assert a[0] == 2 and b[0] == 1 and b[1] < a[1]


def test_decoded_chunk_in_cache_is_used_without_fetching():
    reader = open_store("era5_blocks_v2")
    when = reader._vars[0].coords[0].value(0)
    list(reader.where(variable="2m_temperature", valid_time=when))[0].get_data()  # whole field: caches the chunk
    reader.store.stats.reset()
    got = reader.extract_points(one_point(), variables="2m_temperature", valid_time=when)
    assert reader.store.stats.requests == 0 and reader.store.stats.bytes == 0
    assert got.num_rows == 1


def test_levels_of_one_3d_chunk_share_one_header_and_block_fetch():
    """Three levels live in one chunk: one header probe, and their blocks are fetched by one planned request set."""
    reader = open_store("era5_blocks_v2")
    when = reader._vars[1].coords[0].value(0)
    reader.store.stats.reset()
    table = reader.extract_points(one_point(), variables="temperature", valid_time=when)
    assert table.num_rows == 3
    assert reader.store.stats.requests <= 1 + 3  # one probe, at most one range per level
    assert reader.store.stats.bytes < whole_files("era5_blocks_v2")[STORES / "era5_blocks_v2.zarr" / "temperature" / "0.0.0.0"]


# ---------------------------------------------------------------------------------------------------------------------
# extract_points
# ---------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("stem", [*PARTIAL, *OTHERS])
def test_extract_points_equals_with_locations_to_table(stem):
    reader = open_store(stem)
    locations = locations_for(reader, 60, seed=11)
    got = open_store(stem).extract_points(locations)
    want = open_store(stem).with_locations(locations).to_table(max_workers=1)
    assert got.schema.equals(want.schema)
    assert got.equals(want)


def test_extract_points_selection_and_variables():
    stem = "era5_blocks_v2"
    locations = locations_for(open_store(stem), 30)
    when = open_store(stem)._vars[1].coords[0].value(1)
    got = open_store(stem).extract_points(locations, variables=["temperature"], valid_time=when, level=500)
    want = open_store(stem).with_locations(locations).where(variable="temperature", valid_time=when, level=500).to_table(max_workers=1)
    assert got.equals(want) and got.num_rows > 0
    assert set(got.column("shortName").to_pylist()) == {"temperature"}
    with pytest.raises(KeyError):
        open_store(stem).extract_points(locations, variables="nope")


def test_extract_points_does_not_change_the_reader():
    reader = open_store("era5_blocks_v2")
    before = reader.to_table(max_workers=1)
    reader.extract_points(locations_for(reader, 5), valid_time=reader._vars[0].coords[0].value(0))
    assert reader._locations is None
    assert reader.to_table(max_workers=1).equals(before)
    assert reader.to_table(max_workers=1).column_names[-3:] == ["Latitudes", "Longitudes", "Values"]


def test_extract_points_no_match_is_the_empty_table():
    reader = open_store("era5_blocks_v2")
    empty = reader.extract_points(one_point(), variable="nothing")
    full = reader.extract_points(one_point())
    assert empty.num_rows == 0 and full.num_rows > 0
    assert empty.schema.equals(full.schema)  # the location columns, not only the identifying ones


# ---------------------------------------------------------------------------------------------------------------------
# sharding (T2.9)
# ---------------------------------------------------------------------------------------------------------------------


class RecordingStore(LocalStore):
    """A LocalStore that remembers every ``get_many`` request."""

    def __init__(self, root):
        super().__init__(root)
        self.log: list[tuple[str, int | None, int | None]] = []

    def get_many(self, requests):
        self.log.extend(requests)
        return super().get_many(requests)


def shard_key(key):
    return key.startswith("temperature_2m/c/")


def test_shard_index_is_fetched_once_per_shard():
    store = RecordingStore(STORES / "sharded_blocks_v3.zarr")
    reader = ZarrReader(store)
    locations = locations_for(reader, 20)
    when = [reader._vars[0].coords[0].value(i) for i in range(4)]
    store.log.clear()
    reader.extract_points(locations, valid_time=when[0])  # shard 0 (times 0, 1)
    reader.extract_points(locations, valid_time=when[1])  # the same shard again
    reader.extract_points(locations, valid_time=when[2])  # shard 1
    index_reads = [r for r in store.log if shard_key(r[0]) and r[1] is not None and r[1] < 0]
    assert sorted(r[0] for r in index_reads) == [
        "temperature_2m/c/0/0/0",
        "temperature_2m/c/1/0/0",
    ]  # a suffix range (index at the end, size unknown), once per shard
    assert all(r[2] == 16 * 2 + 4 for r in index_reads)


def test_sharded_gather_reads_only_the_needed_inner_chunks():
    sizes = whole_files("sharded_v3")
    shard = sizes[STORES / "sharded_v3.zarr" / "temperature_2m" / "c" / "0" / "0" / "0"]
    reader = open_store("sharded_v3")
    # one point: one inner chunk (and the index) out of the 4 spatial inner chunks of one time
    reader.store.stats.reset()
    table = reader.extract_points(pa.table({"lat": [80.0], "lon": [200.0]}), valid_time=reader._vars[0].coords[0].value(0))
    assert table.num_rows == 1
    assert reader.store.stats.requests <= 3  # index, then the inner chunk (header probe if it were bigger than 2 KB)
    assert reader.store.stats.bytes < shard / 3, (reader.store.stats.bytes, shard)


def test_sharded_partial_blocks_inside_an_inner_chunk():
    sizes = whole_files("sharded_blocks_v3")
    shard = sizes[STORES / "sharded_blocks_v3.zarr" / "temperature_2m" / "c" / "1" / "0" / "0"]
    reader = open_store("sharded_blocks_v3")
    when = reader._vars[0].coords[0].value(2)
    reader.store.stats.reset()
    table = reader.extract_points(pa.table({"lat": [47.0], "lon": [123.0]}), valid_time=when)
    assert table.num_rows == 1
    stats = reader.store.stats
    assert stats.requests == 3  # index, header probe, block range
    assert stats.bytes < shard / 2, (stats.bytes, shard)
    want = reference_values(open_store("sharded_blocks_v3"), pa.table({"lat": [47.0], "lon": [123.0]}))
    full = open_store("sharded_blocks_v3").with_locations(pa.table({"lat": [47.0], "lon": [123.0]})).where(valid_time=when).to_table()
    assert full.column("value").combine_chunks().equals(table.column("value").combine_chunks())
    assert want.num_chunks > 0


def test_sharded_empty_inner_chunk_is_fill():
    reader = open_store("sharded_blocks_v3", partial_threshold=1.0)
    locations = locations_for(reader, 30)
    when = reader._vars[0].coords[0].value(1)  # the all fill inner chunk
    table = reader.extract_points(locations, valid_time=when)
    assert table.num_rows > 0 and table.column("value").null_count == table.num_rows


def test_get_data_of_a_sharded_field_reads_only_its_inner_chunks():
    sizes = whole_files("sharded_v3")
    shard = sizes[STORES / "sharded_v3.zarr" / "temperature_2m" / "c" / "1" / "0" / "0"]
    reader = open_store("sharded_v3")
    fields = list(reader)
    want = expected_bin("sharded_v3", "temperature_2m")
    size = fields[0]._var.grid.size
    reader.store.stats.reset()
    data = fields[2].get_data()  # time 2: the first of the second shard, which holds 2 times
    assert same_bits(data.column("Values"), want[2 * size : 3 * size])
    stats = reader.store.stats
    assert stats.bytes < shard * 0.75, (stats.bytes, shard)
    for i, field in enumerate(fields):
        assert same_bits(field.get_data().column("Values"), want[i * size : (i + 1) * size])


@pytest.mark.parametrize("stem", ["sharded_v3", "sharded_blocks_v3"])
def test_whole_fields_of_sharded_stores_match_xarray(stem):
    reader = open_store(stem)
    want = expected_bin(stem, "temperature_2m")
    values = pa.concat_tables([f.get_data() for f in reader]).column("Values")
    assert same_bits(values, want)


# ---------------------------------------------------------------------------------------------------------------------
# threads
# ---------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("stem", ["era5_blocks_v2", "sharded_blocks_v3", "sharded_v3", "packed_int16_v2"])
@pytest.mark.parametrize("threshold", [0.5, 1.0])
def test_parallel_to_table_equals_serial(stem, threshold):
    locations = locations_for(open_store(stem), 80, seed=5)
    serial = open_store(stem, partial_threshold=threshold).with_locations(locations).to_table(with_locations=True, max_workers=1)
    for _ in range(3):  # a cold cache each time: the threads race to fetch the same chunks and headers
        parallel = open_store(stem, partial_threshold=threshold).with_locations(locations).to_table(with_locations=True, max_workers=4)
        assert parallel.equals(serial)


# ---------------------------------------------------------------------------------------------------------------------
# HTTP range requests
# ---------------------------------------------------------------------------------------------------------------------


def test_blosc_blocks_over_http_use_range_requests():
    stem = "era5_blocks_v2"
    local = open_store(stem)
    locations = locations_for(local, 2)
    when = local._vars[0].coords[0].value(0)
    want = local.extract_points(locations, variables="2m_temperature", valid_time=when)
    with RangeServer(served_files(STORES / f"{stem}.zarr")) as server:
        reader = ZarrReader(HttpStore(server.base + "/z", merge_gap=0), partial_threshold=1.0)
        server.requests.clear()
        reader.store.stats.reset()
        got = reader.extract_points(locations, variables="2m_temperature", valid_time=when)
        assert got.equals(want)
        chunk_requests = [(p, h) for p, h in server.requests if p == "/z/2m_temperature/0.0.0"]
        assert chunk_requests and all(h and h.startswith("bytes=") for _, h in chunk_requests)
        assert chunk_requests[0][1] == "bytes=0-2047"  # the header probe
        assert reader.store.stats.bytes < whole_files(stem)[STORES / f"{stem}.zarr" / "2m_temperature" / "0.0.0"]


def test_sharded_store_over_http_reads_the_index_with_a_suffix_range():
    stem = "sharded_blocks_v3"
    local = open_store(stem)
    locations = locations_for(local, 15)
    when = local._vars[0].coords[0].value(2)
    want = local.extract_points(locations, valid_time=when)
    with RangeServer(served_files(STORES / f"{stem}.zarr")) as server:
        reader = ZarrReader(HttpStore(server.base + "/z", merge_gap=0))
        server.requests.clear()
        got = reader.extract_points(locations, valid_time=when)
        assert got.equals(want)
        ranged = server.ranged("/z/temperature_2m/c/1/0/0")
        assert ranged[0] == f"bytes=-{16 * 2 + 4}"  # the index at the end of a shard of unknown size
        assert len(ranged) >= 2
        # a whole field also goes through ranges, not through the whole shard
        server.requests.clear()
        field = list(reader.where(valid_time=when))[0]
        assert same_bits(field.get_data().column("Values"), expected_bin(stem, "temperature_2m")[2 * field._var.grid.size : 3 * field._var.grid.size])
        assert all(h is not None for p, h in server.requests if p.startswith("/z/temperature_2m/c/"))


# ---------------------------------------------------------------------------------------------------------------------
# ARCO ERA5 (network)
# ---------------------------------------------------------------------------------------------------------------------

ARCO = "https://storage.googleapis.com/gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3"


@pytest.mark.network
def test_arco_era5_partial_equals_whole_chunk_and_downloads_far_less():
    import datetime
    import time

    points = pa.table({"lat": [47.3, -33.9, 12.5], "lon": [8.5, 151.2, 77.6]})
    when = [datetime.datetime(2020, 1, 1, 0), datetime.datetime(2020, 1, 1, 1)]

    def run(threshold):
        # where() is pushed down to the coordinates: the 1.3 million hours x 37 levels are not enumerated
        reader = ZarrReader(ARCO, variables="temperature", partial_threshold=threshold).where(valid_time=when, level=[500, 850])
        reader.store.stats.reset()
        started = time.perf_counter()
        table = reader.extract_points(points)
        took = time.perf_counter() - started
        stats = reader.store.stats
        print(f"ARCO threshold {threshold}: {stats.bytes / 1e6:.2f} MB, {stats.requests} requests, {took:.1f} s")
        return table, stats

    got, stats = run(1.0)
    assert got.num_rows == 3 * 2 * 2
    want, whole = run(0.0)
    assert got.equals(want)
    assert stats.bytes < 0.05 * 2 * 85e6
    assert whole.bytes > 2 * 60e6


@pytest.mark.parametrize("stem", [*PARTIAL, *OTHERS])
@pytest.mark.parametrize("batch", [1, 3])
def test_extract_points_in_small_batches_gives_the_same_table(stem, batch, monkeypatch):
    """The cells of a gather are fetched and decoded in rounds (bounded memory): the batch size changes nothing."""
    from gribtoarrow import _zarr_partial

    locations = locations_for(open_store(stem), 60, seed=11)
    want = open_store(stem).extract_points(locations)
    monkeypatch.setattr(_zarr_partial, "_BATCH_CELLS", batch)
    assert open_store(stem).extract_points(locations).equals(want)


# ---------------------------------------------------------------------------------------------------------------------
# predicting instead of probing, decoding items of whole chunks, the cache policy
# ---------------------------------------------------------------------------------------------------------------------


def two_chunk_store(tmp_path, second=None):
    """era5_blocks_v2 with its single 2m_temperature chunk repeated as time step 1 (or ``second`` bytes instead)."""
    import shutil

    root = tmp_path / "s.zarr"
    shutil.copytree(STORES / "era5_blocks_v2.zarr", root)
    chunk = root / "2m_temperature" / "0.0.0"
    if second is None:
        shutil.copy(chunk, root / "2m_temperature" / "1.0.0")
    else:
        (root / "2m_temperature" / "1.0.0").write_bytes(second)
    return root


def both_times(reader):
    return [reader._vars[0].coords[0].value(i) for i in range(2)]


def test_geometry_parse():
    from gribtoarrow._zarr_partial import _Geometry

    chunk = (STORES / "era5_blocks_v2.zarr" / "2m_temperature" / "0.0.0").read_bytes()
    geometry = _Geometry.parse(chunk[:16])
    assert isinstance(geometry, _Geometry)
    assert (geometry.typesize, geometry.nbytes, geometry.blocksize) == (4, 37 * 72 * 4, 2048)
    assert _Geometry.parse(chunk[:8]) == "probe"
    assert _Geometry.parse(chunk[:2] + bytes([chunk[2] | 2]) + chunk[3:16]) == "probe"  # memcpyed: no prediction


def test_whole_chunks_are_predicted_without_a_probe(tmp_path):
    root = two_chunk_store(tmp_path)
    many = locations_for(open_store("era5_blocks_v2"), 300)
    reader = ZarrReader(root, partial_threshold=0.5)
    reference = ZarrReader(root, partial_threshold=0)
    reader.store.stats.reset()
    got = reader.extract_points(many, variables="2m_temperature", valid_time=both_times(reader))
    # one probe (to learn the geometry of the array), then both whole chunks (no probe for the second)
    assert reader.store.stats.requests == 3
    assert got.equals(reference.extract_points(many, variables="2m_temperature", valid_time=both_times(reference)))
    assert reader.cache_info()["entries"] == 0


def test_a_chunk_differing_from_the_predicted_header_is_read_correctly(tmp_path):
    """The second chunk is stored raw (blosc memcpyed): not what the first one predicts, read right all the same."""
    import struct

    first = (STORES / "era5_blocks_v2.zarr" / "2m_temperature" / "0.0.0").read_bytes()
    plain = ZarrReader(STORES / "era5_blocks_v2.zarr", partial_threshold=0)
    raw = plain._source.planner.decode_whole(plain._vars[0].array, first, False).buffers()[1].to_pybytes()
    memcpyed = bytes([2, 1, 0x2, 4]) + struct.pack("<III", len(raw), len(raw), len(raw) + 16) + raw
    root = two_chunk_store(tmp_path, memcpyed)
    reference = ZarrReader(root, partial_threshold=0)
    for count in (3, 300):  # few points: partial predicted, the memcpyed header is read; many: whole predicted
        points = locations_for(open_store("era5_blocks_v2"), count)
        for threshold in (0.5, 1.0):
            reader = ZarrReader(root, partial_threshold=threshold)
            got = reader.extract_points(points, variables="2m_temperature", valid_time=both_times(reader))
            assert got.equals(reference.extract_points(points, variables="2m_temperature", valid_time=both_times(reference)))


def test_items_of_a_whole_chunk_are_decoded_without_decoding_the_chunk():
    reader = open_store("era5_blocks_v2")
    array = reader._vars[0].array
    data = (STORES / "era5_blocks_v2.zarr" / "2m_temperature" / "0.0.0").read_bytes()
    items = pa.array([5, 2000, 2663, 2, 1500, 5], pa.int64())
    whole = pa.table(array.core.decode_chunk(data, False)).column(0).combine_chunks()
    header = data[: array.core.blosc_header_length(data[:16])]
    got = pa.table(array.core.blosc_decode_items(header, [(0, data)], items, False)).column(0).combine_chunks()
    assert got.equals(whole.take(items))
    # and the same through the block ranges (the compacted chunk)
    plan = array.core.blosc_plan(header, items)
    pieces = [(o, data[o : o + n]) for o, n in plan]
    again = pa.table(array.core.blosc_decode_items(header, pieces, items, False)).column(0).combine_chunks()
    assert again.equals(got)


def test_point_reads_do_not_fill_the_chunk_cache_but_field_reads_do():
    reader = open_store("era5_blocks_v2")
    when = reader._vars[0].coords[0].value(0)
    reader.extract_points(locations_for(reader, 200), variables="2m_temperature", valid_time=when)
    assert reader.cache_info()["entries"] == 0
    list(reader.where(variable="2m_temperature", valid_time=when))[0].get_data()
    assert reader.cache_info()["entries"] == 1
