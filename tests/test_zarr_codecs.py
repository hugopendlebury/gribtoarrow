"""Native Zarr codec building blocks in gribtoarrow._core: blosc (full decode and block-level getitem), zstd,
zlib / gzip and crc32c. Fixtures are written by tests/data/zarr/make_codec_fixtures.py (numcodecs)."""

import array
import struct
from pathlib import Path

import pytest

from gribtoarrow import _core

pytestmark = pytest.mark.skipif(
    not hasattr(_core, "_zarr_selftest"), reason="built without GRIBTOARROW_WITH_ZARR"
)

DATA = Path(__file__).parent / "data" / "zarr"
TYPESIZE = 4


def read(name: str) -> bytes:
    return (DATA / name).read_bytes()


RAW = read("values.f32")  # 6000 float32 values: every fixture except blosc_lz4_shuffle.bin encodes them
# blosc_lz4_shuffle.bin: 262144 float32 step values (index // 64) * 0.5, exact in float32 (see the generator)
STEPS = array.array("f", ((i >> 6) * 0.5 for i in range(1 << 18))).tobytes()
EXPECTED = {"blosc_lz4_shuffle.bin": STEPS, "blosc_zstd_shuffle.bin": RAW}
BLOSC_FILES = list(EXPECTED)


def header(chunk: bytes) -> tuple[int, int, int, int]:
    """(typesize, nbytes, blocksize, cbytes) from the 16 byte blosc1 header."""
    return chunk[3], *struct.unpack_from("<III", chunk, 4)


def test_crc32c_check_value():
    assert _core._crc32c(b"123456789") == 0xE3069283
    assert _core._crc32c(b"") == 0
    assert _core._crc32c(b"\x00" * 32) == 0x8A9136AA  # RFC 3720 test vector


def test_fixture_values_are_what_the_generator_says():
    vals = array.array("f")
    vals.frombytes(RAW)
    assert len(vals) == 6000
    assert 270 < min(vals) and max(vals) < 291


@pytest.mark.parametrize("name", BLOSC_FILES)
def test_blosc_layout(name):
    chunk = read(name)
    typesize, nbytes, blocksize, cbytes = header(chunk)
    assert (typesize, nbytes, cbytes) == (TYPESIZE, len(EXPECTED[name]), len(chunk))
    assert chunk[2] & 1, "byte shuffle flag"
    assert -(-nbytes // blocksize) >= (4 if "lz4" in name else 3)  # several blocks
    # numcodecs writes blocks from several threads: the offset table is not necessarily increasing
    nblocks = -(-nbytes // blocksize)
    offsets = struct.unpack_from(f"<{nblocks}I", chunk, 16)
    assert len(set(offsets)) == nblocks


@pytest.mark.parametrize("name", BLOSC_FILES)
def test_blosc_full_decompress(name):
    assert _core._zarr_decompress(read(name), "blosc") == EXPECTED[name]


@pytest.mark.parametrize(
    "codec, name",
    [("zstd", "values.zst"), ("zlib", "values.zlib"), ("gzip", "values.gz")],
)
def test_other_codecs_full_decompress(codec, name):
    assert _core._zarr_decompress(read(name), codec) == RAW


def test_zlib_and_gzip_are_interchangeable():
    # inflate auto-detects the wrapper
    assert _core._zarr_decompress(read("values.gz"), "zlib") == RAW
    assert _core._zarr_decompress(read("values.zlib"), "gzip") == RAW


def test_decompress_errors():
    with pytest.raises(ValueError, match="unknown codec"):
        _core._zarr_decompress(b"x", "lzma")
    with pytest.raises(ValueError):
        _core._zarr_decompress(b"not a zstd frame", "zstd")
    with pytest.raises(ValueError):
        _core._zarr_decompress(read("values.zlib")[:100], "zlib")
    with pytest.raises(ValueError):
        _core._zarr_decompress(b"\x00" * 4, "blosc")
    with pytest.raises(ValueError):
        _core._zarr_decompress(read("values.zst")[:200], "zstd")


def ranges(n_items: int) -> list[tuple[int, int]]:
    return [
        (0, 1),
        (0, 5),
        (1023, 2),
        (1000, 100),
        (2999, 3),
        (n_items - 3, 3),
        (n_items - 1, 1),
        (0, n_items),
        (17, 0),
    ]




@pytest.mark.parametrize("name", BLOSC_FILES)
def test_blosc_getitem_matches_full_decode(name):
    expected = EXPECTED[name]
    chunk = read(name)
    for start, n in ranges(len(expected) // TYPESIZE):
        got = _core._zarr_selftest(chunk, TYPESIZE, start, n)
        assert got == expected[start * TYPESIZE : (start + n) * TYPESIZE], (start, n)


@pytest.mark.parametrize("name", BLOSC_FILES)
def test_blosc_getitem_on_sparse_buffer(name):
    """Only header + block offset table + one block present, like a range fetch of that block gives."""
    expected = EXPECTED[name]
    n_items = len(expected) // TYPESIZE
    chunk = read(name)
    typesize, nbytes, blocksize, cbytes = header(chunk)
    nblocks = -(-nbytes // blocksize)
    offsets = struct.unpack_from(f"<{nblocks}I", chunk, 16)
    # block k ends where the next block in FILE order starts (offsets are not sorted by block index)
    by_offset = sorted(offsets) + [cbytes]
    items_per_block = blocksize // typesize
    for k in range(nblocks):
        end = by_offset[by_offset.index(offsets[k]) + 1]
        sparse = bytearray(cbytes)
        sparse[: 16 + 4 * nblocks] = chunk[: 16 + 4 * nblocks]
        sparse[offsets[k] : end] = chunk[offsets[k] : end]
        first = k * items_per_block
        n = min(items_per_block, n_items - first)
        got = _core._zarr_selftest(bytes(sparse), TYPESIZE, first, n)
        assert got == expected[first * TYPESIZE : (first + n) * TYPESIZE], f"block {k}"
        m = min(2, n - 1)  # a sub-range inside the populated block
        got = _core._zarr_selftest(bytes(sparse), TYPESIZE, first + 1, m)
        assert got == expected[(first + 1) * TYPESIZE : (first + 1 + m) * TYPESIZE]


def test_blosc_getitem_errors():
    chunk = read("blosc_lz4_shuffle.bin")
    with pytest.raises(ValueError, match="typesize"):
        _core._zarr_selftest(chunk, 8, 0, 1)
    with pytest.raises(ValueError, match="outside"):
        _core._zarr_selftest(chunk, TYPESIZE, (1 << 18) - 1, 2)
    with pytest.raises(ValueError, match="outside"):
        _core._zarr_selftest(chunk, TYPESIZE, -1, 1)
    with pytest.raises(ValueError):
        _core._zarr_selftest(b"\x00\x01", TYPESIZE, 0, 1)
