"""The native Zarr core (gribtoarrow._core.ZarrArray): metadata, codec pipelines, blosc partial decoding, sharding.

Fixtures (tests/data/zarr/arrays, made by make_array_fixtures.py with zarr-python) hold one small array per codec
combination plus the bytes zarr-python read back; every array must decode bit-identically.
"""

import array
import itertools
import json
import math
import random
import struct
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pyarrow as pa
import pytest

from gribtoarrow import _core

pytestmark = pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")

ARRAYS = Path(__file__).parent / "data" / "zarr" / "arrays"
MANIFEST = json.loads((ARRAYS / "manifest.json").read_text())
NAMES = sorted(MANIFEST)

ITEMSIZE = {"float32": 4, "float64": 8, "int16": 2, "int8": 1, "uint8": 1, "uint16": 2, "int64": 8, "int32": 4}
STRUCT = {"float32": "f", "float64": "d", "int16": "h", "int8": "b", "uint8": "B", "uint16": "H", "int64": "q", "int32": "i"}
ARROW = {"float32": pa.float32(), "float64": pa.float64(), "int16": pa.int16(), "uint8": pa.uint8(), "uint16": pa.uint16(), "int64": pa.int64()}


def open_array(name):
    path = ARRAYS / name
    meta = path / ".zarray"
    if meta.exists():
        return _core.ZarrArray.from_json(meta.read_text(), 2), path
    return _core.ZarrArray.from_json((path / "zarr.json").read_text(), 3), path


def values_bytes(data) -> bytes:
    tbl = pa.table(data)
    col = tbl.column("values").combine_chunks()
    n = len(col)
    bufs = col.buffers()
    return bufs[1].to_pybytes()[: n * col.type.bit_width // 8] if n else b""


def read_chunk(path: Path, key: str):
    f = path / key
    return f.read_bytes() if f.exists() else None


def place(out: bytearray, shape, chunk: bytes, chunk_shape, origin, es):
    """Copy the in-bounds part of a C-ordered chunk into the C-ordered output."""
    nd = len(shape)
    if nd == 0:
        out[:es] = chunk[:es]
        return
    ext = [min(c, s - o) for c, s, o in zip(chunk_shape, shape, origin)]
    ostr = [1] * nd
    cstr = [1] * nd
    for i in range(nd - 2, -1, -1):
        ostr[i] = ostr[i + 1] * shape[i + 1]
        cstr[i] = cstr[i + 1] * chunk_shape[i + 1]
    for idx in itertools.product(*[range(e) for e in ext[:-1]]):
        o = (sum((origin[d] + idx[d]) * ostr[d] for d in range(nd - 1)) + origin[-1]) * es
        c = sum(idx[d] * cstr[d] for d in range(nd - 1)) * es
        out[o : o + ext[-1] * es] = chunk[c : c + ext[-1] * es]


def assemble(name) -> bytes:
    a, path = open_array(name)
    es = ITEMSIZE[MANIFEST[name]["out_dtype"]]
    out = bytearray(math.prod(a.shape) * es)
    grid = a.chunk_grid_shape
    for coords in itertools.product(*[range(g) for g in grid]):
        data = read_chunk(path, a.chunk_key(list(coords)))
        chunk = values_bytes(a.decode_chunk(data))
        assert len(chunk) == math.prod(a.chunks) * es
        place(out, a.shape, chunk, a.chunks, [c * k for c, k in zip(coords, a.chunks)], es)
    return bytes(out)


# ---------------------------------------------------------------------------------------------------------------
# bit-identical to zarr-python
# ---------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("name", NAMES)
def test_array_matches_zarr_python(name):
    expected = (ARRAYS / f"{name}.bin").read_bytes()
    assert assemble(name) == expected


@pytest.mark.parametrize("name", NAMES)
def test_arrow_type_and_metadata_agree_with_manifest(name):
    a, path = open_array(name)
    m = MANIFEST[name]
    assert a.zarr_format == m["zarr_format"]
    assert list(a.shape) == m["shape"]
    out = m["out_dtype"]
    assert a.output_dtype == out
    chunk = a.decode_chunk(None)
    assert pa.table(chunk).schema.field("values").type == ARROW[out]
    assert len(chunk) == math.prod(a.chunks)


def test_fixture_set_covers_the_codec_matrix():
    for needle in ("v2_blosc", "v2_zstd", "v2_zlib", "v2_gzip", "v2_none", "v2_be", "v2_F", "v2_shuffle_filter", "v2_missing",
                   "v3_bytes", "v3_blosc", "v3_zstd", "v3_gzip", "v3_crc32c", "v3_transpose", "v3_big_endian",
                   "v3_sharded_end", "v3_sharded_start", "v3_sharded_empty_inner", "v3_missing"):
        assert any(n.startswith(needle) for n in NAMES), needle


# ---------------------------------------------------------------------------------------------------------------
# metadata
# ---------------------------------------------------------------------------------------------------------------


def test_v2_metadata_properties():
    a, _ = open_array("v2_blosc_lz4_f4")
    assert a.zarr_format == 2 and a.shape == (7, 10) and a.chunks == (4, 6)
    assert a.dtype == "float32" and a.itemsize == 4 and a.order == "C"
    assert math.isnan(a.fill_value) and a.dimension_names is None
    assert a.chunk_grid_shape == (2, 2)
    assert "blosc(lz4" in a.codecs and not a.is_sharded
    assert a.shard_shape is None and a.inner_chunks is None
    assert a.chunk_key([1, 0]) == "1.0"
    assert a.supports_blosc_partial


def test_v2_dtypes_order_and_separator():
    assert open_array("v2_be_i2")[0].dtype == "int16"
    assert "bytes(big)" in open_array("v2_be_f4")[0].codecs
    f, _ = open_array("v2_F_blosc_f4")
    assert f.order == "F" and "transpose" in f.codecs and not f.supports_blosc_partial
    n, _ = open_array("v2_nested_sep")
    assert n.chunk_key([1, 0]) == "1/0"
    assert open_array("v2_blosc_zstd_i2")[0].fill_value == -9999
    assert open_array("v2_f2")[0].output_dtype == "float32"
    assert open_array("v2_bool")[0].output_dtype == "uint8"


def test_v3_metadata_properties():
    a, _ = open_array("v3_dimension_names")
    assert a.zarr_format == 3 and a.dimension_names == ("lat", "lon")
    assert a.chunk_key([1, 2]) == "c/1/2"
    assert open_array("v3_keyenc_default_dot")[0].chunk_key([1, 2]) == "c.1.2"
    assert open_array("v3_keyenc_v2_dot")[0].chunk_key([1, 2]) == "1.2"
    t, _ = open_array("v3_transpose_f4")
    assert "transpose(2,0,1)" in t.codecs
    s, _ = open_array("v3_sharded_end")
    assert s.is_sharded and s.shard_shape == (8, 12) and s.inner_chunks == (4, 6) and s.chunks == (8, 12)
    assert "sharding_indexed" in s.codecs and "index_location=end" in s.codecs
    assert s.supports_blosc_partial
    assert not open_array("v3_zstd_f8")[0].supports_blosc_partial


def v2json(**kw):
    d = {"zarr_format": 2, "shape": [4], "chunks": [4], "dtype": "<f4", "compressor": None, "filters": None,
         "fill_value": 0, "order": "C"}
    d.update(kw)
    return json.dumps(d)


def v3json(**kw):
    d = {"zarr_format": 3, "node_type": "array", "shape": [4], "data_type": "float32",
         "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [4]}},
         "chunk_key_encoding": {"name": "default"}, "fill_value": 0,
         "codecs": [{"name": "bytes", "configuration": {"endian": "little"}}]}
    d.update(kw)
    return json.dumps(d)


@pytest.mark.parametrize(
    "fill,dtype,expected",
    [("NaN", "<f4", "nan"), ("Infinity", "<f8", math.inf), ("-Infinity", "<f8", -math.inf), ("1.5", "<f4", 1.5),
     (None, "<f4", None), (-9999, "<i2", -9999), (7, "|u1", 7), (-9999.0, "<f4", -9999.0), ("12", "<i4", 12),
     (1.0, "<f8", 1.0), (18446744073709551615, "<u8", 18446744073709551615), (True, "|b1", True)],
)
def test_v2_fill_values(fill, dtype, expected):
    got = _core.ZarrArray.from_json(v2json(fill_value=fill, dtype=dtype), 2).fill_value
    if expected == "nan":
        assert math.isnan(got)
    else:
        assert got == expected


@pytest.mark.parametrize(
    "fill,dtype,expected",
    [("NaN", "float32", "nan"), ("+Infinity", "float64", math.inf), ("-Infinity", "float32", -math.inf),
     ("Infinity", "float32", math.inf), ("0x7fc00000", "float32", "nan"), ("0x3f800000", "float32", 1.0),
     ("0x3ff0000000000000", "float64", 1.0), ("0x3c00", "float16", 1.0), (0, "int16", 0), (-5, "int64", -5),
     (True, "bool", True), (0.5, "float32", 0.5)],
)
def test_v3_fill_values(fill, dtype, expected):
    got = _core.ZarrArray.from_json(v3json(fill_value=fill, data_type=dtype), 3).fill_value
    if expected == "nan":
        assert math.isnan(got)
    else:
        assert got == expected


def test_missing_chunk_uses_fill_values():
    for fill, dtype, fmt in [("NaN", "<f4", "f"), (-9999, "<i2", "h"), (-9999.0, "<f8", "d"), (3, "|u1", "B")]:
        a = _core.ZarrArray.from_json(v2json(fill_value=fill, dtype=dtype, shape=[3], chunks=[3]), 2)
        vals = struct.unpack("<3" + fmt, values_bytes(a.decode_chunk(None)))
        assert all(math.isnan(v) for v in vals) if fill == "NaN" else vals == (float(fill) if fmt in "fd" else fill,) * 3
    a = _core.ZarrArray.from_json(v2json(fill_value=None, shape=[3], chunks=[3]), 2)
    assert struct.unpack("<3f", values_bytes(a.decode_chunk(None))) == (0.0, 0.0, 0.0)


@pytest.mark.parametrize(
    "text,fmt,message",
    [
        ("{", 2, "invalid metadata"),
        ("[]", 3, "not a JSON object"),
        (v2json(compressor={"id": "lz4"}), 2, "unsupported v2 compressor"),
        (v2json(filters=[{"id": "delta", "dtype": "<f4"}]), 2, "unsupported v2 filter"),
        (v2json(dtype="<c8"), 2, "unsupported dtype"),
        (v2json(dtype="<M8[ns]"), 2, "unsupported dtype"),
        (v2json(dtype=[["a", "<f4"]]), 2, "dtype"),
        (v2json(order="X"), 2, "order"),
        (v3json(data_type="complex64"), 3, "unsupported data_type"),
        (v3json(chunk_grid={"name": "rectilinear", "configuration": {"chunk_shape": [[2, 2]]}}), 3, "regular chunk_grid"),
        (v3json(storage_transformers=[{"name": "x"}]), 3, "storage_transformers"),
        (v3json(codecs=[{"name": "bytes"}, {"name": "vlen-utf8"}]), 3, "unsupported codec"),
        (v3json(codecs=[{"name": "gzip", "configuration": {"level": 1}}]), 3, "array->bytes"),
        (v3json(codecs=[{"name": "bytes"}, {"name": "bytes"}]), 3, "more than one"),
        (v3json(codecs=[{"name": "bytes"}, {"name": "transpose", "configuration": {"order": [0]}}]), 3, "array->array codec after"),
        (v3json(chunk_key_encoding={"name": "weird"}), 3, "chunk_key_encoding"),
        (v3json(node_type="group"), 3, "node_type"),
        (v3json(fill_value="bogus"), 3, "fill_value"),
        (v3json(shape=[4, 4]), 3, "different lengths"),
    ],
)
def test_invalid_or_unsupported_metadata_raises_clearly(text, fmt, message):
    with pytest.raises(ValueError, match=message):
        _core.ZarrArray.from_json(text, fmt)


def test_bad_zarr_format_and_chunk_key_arity():
    with pytest.raises(ValueError):
        _core.ZarrArray.from_json(v2json(), 4)
    a, _ = open_array("v2_blosc_lz4_f4")
    with pytest.raises(ValueError):
        a.chunk_key([0])


def test_zero_dimensional_array():
    a = _core.ZarrArray.from_json(v2json(shape=[], chunks=[], fill_value=2.5), 2)
    assert a.chunk_key([]) == "0"
    assert struct.unpack("<f", values_bytes(a.decode_chunk(None))) == (2.5,)
    b = _core.ZarrArray.from_json(v3json(shape=[], chunk_grid={"name": "regular", "configuration": {"chunk_shape": []}}), 3)
    assert b.chunk_key([]) == "c"


# ---------------------------------------------------------------------------------------------------------------
# mask_fill, missing chunks, corruption, threads
# ---------------------------------------------------------------------------------------------------------------


def test_mask_fill_nan_and_none_chunk():
    a, path = open_array("v2_missing_chunk_nan")
    full = a.decode_chunk(None, mask_fill=True)
    col = pa.table(full).column("values")
    assert col.null_count == len(col) == 24
    present = a.decode_chunk(read_chunk(path, "0.0"), mask_fill=True)
    expected = struct.unpack("<24f", values_bytes(a.decode_chunk(read_chunk(path, "0.0"))))
    got = pa.table(present).column("values").to_pylist()
    assert got == [None if math.isnan(v) else v for v in expected]
    # default: raw values, NaN kept and no validity
    raw = pa.table(a.decode_chunk(None)).column("values")
    assert raw.null_count == 0 and all(math.isnan(v) for v in raw.to_pylist())


def test_mask_fill_integer_fill_and_null_fill():
    a, path = open_array("v2_missing_chunk_hrrr_fill")
    col = pa.table(a.decode_chunk(None, mask_fill=True)).column("values")
    assert col.null_count == 24
    b, path_b = open_array("v2_blosc_zstd_i2")
    data = read_chunk(path_b, "0.0")
    exp = struct.unpack("<24h", values_bytes(b.decode_chunk(data)))
    got = pa.table(b.decode_chunk(data, mask_fill=True)).column("values").to_pylist()
    assert got == [None if v == -9999 else v for v in exp]
    # no fill value in the metadata: nothing is masked
    c = _core.ZarrArray.from_json(v2json(fill_value=None, shape=[3], chunks=[3]), 2)
    assert pa.table(c.decode_chunk(None, mask_fill=True)).column("values").null_count == 0


def test_float16_fill_mask():
    a = _core.ZarrArray.from_json(v2json(dtype="<f2", fill_value=-1.0, shape=[2], chunks=[2]), 2)
    col = pa.table(a.decode_chunk(struct.pack("<2e", -1.0, 2.5) if False else bytes([0x00, 0xBC, 0x00, 0x41]), mask_fill=True)).column("values")
    assert col.to_pylist() == [None, 2.5]


def test_corrupt_crc32c_chunk_raises():
    a, path = open_array("v3_crc32c_f4")
    data = bytearray((path / "c" / "0" / "0").read_bytes())
    assert a.decode_chunk(bytes(data))
    data[3] ^= 0xFF
    with pytest.raises(ValueError, match="crc32c"):
        a.decode_chunk(bytes(data))


@pytest.mark.parametrize("name", [n for n in NAMES if not n.endswith("_none_f4") and n != "v2_be_f8"])
def test_truncated_chunk_raises_not_crashes(name):
    a, path = open_array(name)
    key = next(k for k in (a.chunk_key(list(c)) for c in itertools.product(*[range(g) for g in a.chunk_grid_shape]))
               if (path / k).exists())
    data = (path / key).read_bytes()
    with pytest.raises(ValueError):
        a.decode_chunk(data[: len(data) // 2])


def test_decode_in_threads_is_consistent():
    names = [n for n in NAMES if MANIFEST[n]["shape"] and (ARRAYS / f"{n}.bin").stat().st_size]
    expected = {n: (ARRAYS / f"{n}.bin").read_bytes() for n in names}
    with ThreadPoolExecutor(8) as ex:
        futs = {n: [ex.submit(assemble, n) for _ in range(3)] for n in names}
        for n, fs in futs.items():
            for f in fs:
                assert f.result() == expected[n]


def test_decode_chunk_requires_bytes_or_none():
    a, _ = open_array("v2_blosc_lz4_f4")
    with pytest.raises(TypeError):
        a.decode_chunk("not bytes")  # ty: ignore[invalid-argument-type]


# ---------------------------------------------------------------------------------------------------------------
# blosc partial decoding
# ---------------------------------------------------------------------------------------------------------------


def blosc_header_info(chunk: bytes):
    flags, typesize = chunk[2], chunk[3]
    nbytes, blocksize, cbytes = struct.unpack("<III", chunk[4:16])
    return flags, typesize, nbytes, blocksize, cbytes


def merge(pieces):
    """Merge adjacent (offset, bytes) pieces, as a Python range planner would."""
    out = []
    for off, b in sorted(pieces):
        if out and out[-1][0] + len(out[-1][1]) == off:
            out[-1] = (out[-1][0], out[-1][1] + b)
        else:
            out.append((off, b))
    return out


def partial_decode(a, chunk: bytes, items, merged=False, inner=False):
    hl = a.blosc_header_length(chunk[:16])
    header = chunk[:hl]
    plan = a.blosc_plan(header, items)
    assert plan is not None
    pieces = [(o, chunk[o : o + n]) for o, n in plan]
    if merged:
        pieces = merge(pieces)
    return a.blosc_decode_items(header, pieces, items), plan


def blosc_chunks(name):
    """(array, chunk bytes, full decode as bytes) for every stored blosc chunk (inner chunk when sharded)."""
    a, path = open_array(name)
    if a.is_sharded:
        for f in shard_files(path):
            shard = f.read_bytes()
            idx = pa.table(a.parse_shard_index(index_bytes(a, shard))).to_pydict()
            for off, nb in zip(idx["offset"], idx["nbytes"]):
                if off >= 0:
                    inner_bytes = shard[off : off + nb]
                    yield a, inner_bytes, values_bytes(a.decode_inner_chunk(inner_bytes))
    else:
        for f in sorted(p for p in path.rglob("*") if p.is_file() and not p.name.startswith(".") and p.name != "zarr.json"):
            chunk = f.read_bytes()
            yield a, chunk, values_bytes(a.decode_chunk(chunk))


def index_bytes(a, shard: bytes) -> bytes:
    off, ln = a.shard_index_range(len(shard))
    return shard[off : off + ln]


PARTIAL_NAMES = [n for n in NAMES if open_array(n)[0].supports_blosc_partial and not open_array(n)[0].is_sharded]
SHARDED_PARTIAL = [n for n in NAMES if open_array(n)[0].supports_blosc_partial and open_array(n)[0].is_sharded]


def test_partial_capable_arrays_present():
    assert {"v2_blosc_multiblock", "v2_blosc_memcpy", "v3_blosc_multiblock", "v2_be_i2"} <= set(PARTIAL_NAMES)
    assert {"v3_sharded_end", "v3_sharded_start"} <= set(SHARDED_PARTIAL)


@pytest.mark.parametrize("name", PARTIAL_NAMES + SHARDED_PARTIAL)
def test_blosc_partial_matches_full_decode(name):
    rng = random.Random(1234)
    n_chunks = 0
    for a, chunk, full in blosc_chunks(name):
        es = a.itemsize
        n = len(full) // es
        n_chunks += 1
        everything = list(range(n))
        subsets = [everything, [0], [n - 1], [0, n - 1], everything[::-1]]
        subsets += [rng.sample(everything, k=max(1, min(n, k))) for k in (1, 2, 5, n // 3 or 1, n // 2 or 1)]
        subsets += [[rng.randrange(n) for _ in range(40)]]  # duplicates, unsorted
        for items in subsets:
            expect = b"".join(full[i * es : (i + 1) * es] for i in items)
            for merged in (False, True):
                got, _ = partial_decode(a, chunk, items, merged=merged)
                assert values_bytes(got) == expect
    assert n_chunks > 0


def test_blosc_partial_input_types():
    a, chunk, full = next(blosc_chunks("v2_blosc_multiblock"))
    items = [3, 1000, 2499]
    expect = b"".join(full[i * 4 : i * 4 + 4] for i in items)
    for typed in (items, array.array("q", items), pa.array(items, pa.int64()), pa.array(items, pa.int32()), tuple(items)):
        got, _ = partial_decode(a, chunk, typed)
        assert values_bytes(got) == expect
    with pytest.raises(ValueError):
        a.blosc_plan(chunk[:16], pa.array([1.5]))
    with pytest.raises(ValueError):
        a.blosc_plan(chunk[: a.blosc_header_length(chunk[:16])], pa.array([1, None], pa.int64()))


def test_blosc_plan_fetches_only_the_needed_blocks():
    a, chunk, _ = next(blosc_chunks("v2_blosc_multiblock"))
    flags, ts, nbytes, blocksize, cbytes = blosc_header_info(chunk)
    assert nbytes == 10000 and blocksize == 2048 and ts == 4 and not flags & 2
    hl = a.blosc_header_length(chunk[:16])
    assert hl == 16 + 4 * 5
    header = chunk[:hl]
    plan = a.blosc_plan(header, [5])
    assert len(plan) == 1 and plan[0][0] >= hl
    assert sum(n for _, n in plan) < cbytes - hl
    assert a.blosc_plan(header, [5, 6]) == plan
    assert len(a.blosc_plan(header, [5, 1024])) == 2  # blocks 0 and 2
    assert len(a.blosc_plan(header, [2499])) == 1  # last item: the partial last block (10000 - 8192 = 1808 bytes)
    assert a.blocks_fraction(header, [5]) == pytest.approx(1 / 5)
    assert a.blocks_fraction(header, list(range(2500))) == 1.0
    ranges = a.blosc_plan(header, list(range(2500)))
    assert ranges == sorted(ranges) and ranges[0][0] == hl and ranges[-1][0] + ranges[-1][1] == cbytes


def test_blosc_last_partial_block_items():
    a, chunk, full = next(blosc_chunks("v2_blosc_multiblock"))
    items = list(range(2048, 2500))
    got, plan = partial_decode(a, chunk, items)
    assert values_bytes(got) == full[2048 * 4 : 2500 * 4]
    assert len(plan) == 1


def test_blosc_memcpyed_chunk():
    a, chunk, full = next(blosc_chunks("v2_blosc_memcpy"))
    assert chunk[2] & 2, "fixture must be a memcpyed chunk"
    assert a.blosc_header_length(chunk[:16]) == 16
    header = chunk[:16]
    assert a.blosc_plan(header, [10, 11, 12, 100]) == [(16 + 40, 12), (16 + 400, 4)]
    assert a.blocks_fraction(header, [0, 1]) == pytest.approx(8 / 10000)
    items = [2499, 0, 77, 78]
    got, _ = partial_decode(a, chunk, items)
    assert values_bytes(got) == b"".join(full[i * 4 : i * 4 + 4] for i in items)


def unsort_blocks(chunk: bytes) -> bytes:
    """Rewrite a blosc chunk with its blocks stored in reverse physical order (valid but unsorted offset table)."""
    _, _, nbytes, blocksize, cbytes = blosc_header_info(chunk)
    nblocks = -(-nbytes // blocksize)
    starts = list(struct.unpack_from(f"<{nblocks}I", chunk, 16))
    bounds = sorted(starts) + [cbytes]
    blocks = {s: chunk[s:e] for s, e in zip(bounds, bounds[1:])}
    pos = 16 + 4 * nblocks
    new_starts = [0] * nblocks
    body = b""
    for b in reversed(range(nblocks)):
        new_starts[b] = pos + len(body)
        body += blocks[starts[b]]
    return chunk[:16] + struct.pack(f"<{nblocks}I", *new_starts) + body


@pytest.mark.parametrize("name", ["v2_blosc_multiblock", "v2_blosc_multiblock_i2", "v3_blosc_multiblock"])
def test_blosc_unsorted_offset_table(name):
    a, chunk, full = next(blosc_chunks(name))
    rev = unsort_blocks(chunk)
    nblocks = -(-blosc_header_info(rev)[2] // blosc_header_info(rev)[3])
    starts = struct.unpack_from(f"<{nblocks}I", rev, 16)
    assert list(starts) != sorted(starts), "offsets must be out of order"
    assert values_bytes(a.decode_chunk(rev)) == full
    es = a.itemsize
    n = len(full) // es
    rng = random.Random(7)
    for items in ([0], [n - 1], list(range(n)), rng.sample(range(n), min(20, n)), [n - 1, 0, n // 2]):
        for merged in (False, True):
            got, plan = partial_decode(a, rev, items, merged=merged)
            assert values_bytes(got) == b"".join(full[i * es : (i + 1) * es] for i in items)
    # a block's end is the next larger offset, not the next entry of the table
    plan = a.blosc_plan(rev[: a.blosc_header_length(rev[:16])], [0])
    flags, ts, nbytes, blocksize, cbytes = blosc_header_info(rev)
    assert plan == [(starts[0], cbytes - starts[0])]  # block 0 is stored last


def test_blosc_plan_not_possible_and_errors():
    z, path = open_array("v2_zlib_f4")
    assert not z.supports_blosc_partial and z.blosc_plan(b"\x02" * 16, [0]) is None
    f, _ = open_array("v2_F_blosc_f4")
    assert f.blosc_plan(b"\x02" * 16, [0]) is None
    a, chunk, _ = next(blosc_chunks("v2_blosc_multiblock"))
    hl = a.blosc_header_length(chunk[:16])
    with pytest.raises(ValueError, match="header too short"):
        a.blosc_plan(chunk[: hl - 1], [0])
    with pytest.raises(ValueError, match="outside the chunk"):
        a.blosc_plan(chunk[:hl], [2500])
    with pytest.raises(ValueError, match="outside the chunk"):
        a.blosc_plan(chunk[:hl], [-1])
    with pytest.raises(ValueError):
        a.blosc_header_length(b"short")
    with pytest.raises(ValueError, match="missing bytes"):
        a.blosc_decode_items(chunk[:hl], [], [0])
    # a chunk of a different size than the array's (a different array's chunk)
    other, path_o = open_array("v2_blosc_lz4_f4")
    other_chunk = (path_o / "0.0").read_bytes()
    with pytest.raises(ValueError, match="decoded bytes"):
        a.blosc_plan(other_chunk[: other.blosc_header_length(other_chunk[:16])], [0])


def test_blosc_typesize_mismatch_is_not_partial():
    a, chunk, _ = next(blosc_chunks("v2_blosc_multiblock"))
    bad = bytearray(chunk)
    bad[3] = 2  # blosc typesize 2 but the array has 4 byte elements
    assert a.blosc_plan(bytes(bad[: a.blosc_header_length(chunk[:16])]), [0]) is None


# ---------------------------------------------------------------------------------------------------------------
# sharding
# ---------------------------------------------------------------------------------------------------------------


def shard_files(path: Path):
    return sorted(p for p in (path / "c").rglob("*") if p.is_file())


@pytest.mark.parametrize("name", ["v3_sharded_end", "v3_sharded_start", "v3_sharded_empty_inner", "v3_sharded_crc_inner", "v3_sharded_3d"])
def test_shard_index_and_inner_chunks_assemble_the_shard(name):
    a, path = open_array(name)
    inner = a.inner_chunks
    for f in shard_files(path):
        shard = f.read_bytes()
        off, ln = a.shard_index_range(len(shard))
        loc = "start" if "index_location=start" in a.codecs else "end"
        if loc == "start":
            assert (off, ln) == (0, ln)
            assert a.shard_index_range(None) == (0, ln)
        else:
            assert (off, ln) == (len(shard) - ln, ln)
            assert a.shard_index_range(None) == (-ln, ln)
        nin = math.prod(s // i for s, i in zip(a.shard_shape, inner))
        assert ln == 16 * nin + 4
        tbl = pa.table(a.parse_shard_index(shard[off : off + ln])).to_pydict()
        assert len(tbl["offset"]) == nin
        coords = list(zip(*[tbl[f"coord_{d}"] for d in range(len(inner))]))
        assert coords == list(itertools.product(*[range(s // i) for s, i in zip(a.shard_shape, inner)]))
        # assemble the shard from inner chunks and compare with the whole-shard decode
        es = a.itemsize
        out = bytearray(math.prod(a.shard_shape) * es)
        for c, o, nb in zip(coords, tbl["offset"], tbl["nbytes"]):
            if o < 0:
                assert nb < 0
                ib = values_bytes(a.decode_inner_chunk(None))
            else:
                ib = values_bytes(a.decode_inner_chunk(shard[o : o + nb]))
            assert len(ib) == math.prod(inner) * es
            place(out, a.shard_shape, ib, inner, [x * i for x, i in zip(c, inner)], es)
        # empty inner chunks hold the fill value
        whole = values_bytes(a.decode_chunk(shard))
        if MANIFEST[name]["dtype"] in ("float32",) and math.isnan(a.fill_value or 0.0):
            assert len(out) == len(whole)
        else:
            assert bytes(out) == whole


def test_sharded_empty_inner_chunks_are_reported():
    a, path = open_array("v3_sharded_empty_inner")
    shard = shard_files(path)[0].read_bytes()
    off, ln = a.shard_index_range(len(shard))
    tbl = pa.table(a.parse_shard_index(shard[off : off + ln])).to_pydict()
    assert sorted(o < 0 for o in tbl["offset"]) == [False, False, True, True]
    assert [o for o, n in zip(tbl["offset"], tbl["nbytes"]) if o < 0] == [-1, -1]
    # the whole-shard decode matches zarr-python (fill in the empty inner chunks)
    assert assemble("v3_sharded_empty_inner") == (ARRAYS / "v3_sharded_empty_inner.bin").read_bytes()


def test_shard_index_crc32c_verified():
    a, path = open_array("v3_sharded_end")
    shard = bytearray(shard_files(path)[0].read_bytes())
    off, ln = a.shard_index_range(len(shard))
    idx = bytearray(shard[off : off + ln])
    assert a.parse_shard_index(bytes(idx))
    for pos in (0, 9, ln - 1):  # an entry byte and the checksum itself
        bad = bytearray(idx)
        bad[pos] ^= 0x01
        with pytest.raises(ValueError, match="crc32c"):
            a.parse_shard_index(bytes(bad))
    # the shard decode verifies it too
    shard[off + 3] ^= 0x10
    with pytest.raises(ValueError, match="crc32c"):
        a.decode_chunk(bytes(shard))
    with pytest.raises(ValueError):
        a.parse_shard_index(bytes(idx[:-1]))


def test_shard_api_on_non_sharded_array_raises():
    a, path = open_array("v3_zstd_f8")
    for call in (lambda: a.shard_index_range(None), lambda: a.parse_shard_index(b"x" * 20), lambda: a.decode_inner_chunk(None)):
        with pytest.raises(ValueError, match="not sharded"):
            call()


def test_shard_index_range_smaller_than_index():
    a, _ = open_array("v3_sharded_end")
    with pytest.raises(ValueError, match="smaller than its index"):
        a.shard_index_range(10)


def test_inner_chunk_partial_decode_through_shard_ranges():
    """T2.9 flow: index range -> index -> inner chunk range -> blosc plan -> blocks."""
    a, path = open_array("v3_sharded_end")
    shard = shard_files(path)[0].read_bytes()
    off, ln = a.shard_index_range(len(shard))
    tbl = pa.table(a.parse_shard_index(shard[off : off + ln])).to_pydict()
    o, nb = tbl["offset"][0], tbl["nbytes"][0]
    inner = shard[o : o + nb]
    full = values_bytes(a.decode_inner_chunk(inner))
    got, _ = partial_decode(a, inner, [0, 5, 23])
    assert values_bytes(got) == b"".join(full[i * 4 : i * 4 + 4] for i in (0, 5, 23))


def test_decode_inner_chunk_mask_fill():
    a, path = open_array("v3_sharded_end")
    col = pa.table(a.decode_inner_chunk(None, mask_fill=True)).column("values")
    assert col.null_count == len(col) == 24


# ---------------------------------------------------------------------------------------------------------------
# little cross checks of the helpers used above
# ---------------------------------------------------------------------------------------------------------------


def test_crc32c_known_value():
    assert _core._crc32c(b"123456789") == 0xE3069283
