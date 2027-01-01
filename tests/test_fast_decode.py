"""Our own decoder (src/fastdecode.cpp) must give the same bits as ecCodes, and leave the rest to it.

Messages are built here (random packed integers behind the header of a small fixture), so every bit width and many scale
factors are covered without more fixture files. `_setFastDecode(False)` gives the ecCodes result to compare with.
"""
import ctypes
import random
import struct
from pathlib import Path

import pyarrow as pa
import pytest

from gribtoarrow import GribReader, _core

HERE = Path(__file__).resolve().parent
# ecCodes unpacks into an unsigned long. Where that has 32 bits (Windows) it loses the top bits of the integers of these widths
# that are spread over 5 bytes, so its values are wrong and there is nothing to compare with.
WRONG_IN_ECCODES = (27, 29, 30, 31) if ctypes.sizeof(ctypes.c_long) == 4 else ()
GRIB1, GRIB2 = "norway_iscans_negatively.grb", "windows_gfs_f003.grib2"


@pytest.fixture(autouse=True)
def restore():
    yield
    _core._setFastDecode(True)
    _core._setValueExtractionMode(0)


def first_message(name):
    data = (HERE / name).read_bytes()
    start = data.index(b"GRIB")
    size = int.from_bytes(data[start + 4:start + 7], "big") if data[start + 7] == 1 else int.from_bytes(data[start + 8:start + 16], "big")
    return data[start:start + size]


def sign_magnitude(x):
    return struct.pack(">H", abs(x) | (0x8000 if x < 0 else 0))


def pack(integers, bits):
    """The integers end to end, zero padded to whole bytes, and the number of padding bits."""
    total = len(integers) * bits
    padding = -total % 8
    joined = 0
    for x in integers:
        joined = joined << bits | x
    return (joined << padding).to_bytes((total + padding) // 8, "big"), padding


def grib2(integers, bits, reference, binary, decimal, mask=None):
    representation = struct.pack(">IBIHf", 21, 5, len(integers), 0, reference) + sign_magnitude(binary) + sign_magnitude(decimal) + bytes([bits, 0])
    return grib2_message(representation, pack(integers, bits)[0], mask)


def grib2_message(representation, data, mask=None):
    """Sections 5 - 7 behind the other sections of a fixture of 20 points."""
    template = first_message(GRIB2)
    out, at = template[:16], 16
    while template[at:at + 4] != b"7777":
        size = int.from_bytes(template[at:at + 4], "big")
        if template[at + 4] < 5:
            out += template[at:at + size]
        at += size
    out += representation
    if mask is None:
        out += struct.pack(">IBB", 6, 6, 255)
    else:
        packed_mask = pack(mask, 1)[0]
        out += struct.pack(">IBB", 6 + len(packed_mask), 6, 0) + packed_mask
    out += struct.pack(">IB", 5 + len(data), 7) + data + b"7777"
    return out[:8] + struct.pack(">Q", len(out)) + out[16:]


def grib1(integers, bits, reference, binary, decimal, mask=None):
    """`reference` is the 4 bytes of an IBM float."""
    template = first_message(GRIB1)
    pds_size = int.from_bytes(template[8:11], "big")
    pds = bytearray(template[8:8 + pds_size])
    pds[7] = 128 | (64 if mask is not None else 0)
    pds[26:28] = sign_magnitude(decimal)
    grid = 8 + pds_size
    body = bytes(pds) + template[grid:grid + int.from_bytes(template[grid:grid + 3], "big")]
    if mask is not None:
        packed_mask, unused = pack(mask, 1)
        if len(packed_mask) % 2:  # sections have an even length
            packed_mask, unused = packed_mask + b"\0", unused + 8
        body += (6 + len(packed_mask)).to_bytes(3, "big") + bytes([unused, 0, 0]) + packed_mask
    data, unused = pack(integers, bits)
    if len(data) % 2 == 0:
        data, unused = data + b"\0", unused + 8
    body += (11 + len(data)).to_bytes(3, "big") + bytes([unused]) + sign_magnitude(binary) + reference + bytes([bits]) + data
    return b"GRIB" + (8 + len(body) + 4).to_bytes(3, "big") + b"\1" + body + b"7777"


POINTS = {1: 1029, 2: 20}


def random_message(rng, edition, bits, masked):
    n = POINTS[edition]
    mask = [int(rng.random() < 0.6) for _ in range(n)] if masked else None
    if mask is not None:
        mask[0] = 1  # not empty
    count = sum(mask) if mask is not None else n
    integers = [rng.choice((0, 2**bits - 1, rng.getrandbits(bits))) for _ in range(count)]
    binary, decimal = rng.randint(-40, 20), rng.randint(-12, 12)
    if edition == 2:
        return grib2(integers, bits, rng.uniform(-1e4, 1e4), binary, decimal, mask)
    return grib1(integers, bits, bytes([rng.choice((0, 128)) + rng.randint(60, 70), *rng.randbytes(3)]), binary, decimal, mask)


def values(data, fast):
    """The bits (None: missing) of every message after the first, whose values come with the coordinates from
    ecCodes, and how many messages the decoder handled."""
    _core._setFastDecode(fast)
    before = _core._fastDecodeCount()
    out = []
    for message in GribReader.from_bytes(data):
        column = message.get_data()["Values"].combine_chunks()
        out.append(column.cast(pa.float64()).view(pa.int64()).to_pylist())
    return out[1:], _core._fastDecodeCount() - before


@pytest.mark.parametrize("masked", [False, True], ids=["plain", "bitmap"])
@pytest.mark.parametrize("edition", [1, 2])
def test_same_bits_as_eccodes_for_every_width(edition, masked):
    rng = random.Random(100 * edition + masked)
    messages = [random_message(rng, edition, bits, masked) for bits in [8] + 8 * list(range(1, 33)) if bits not in WRONG_IN_ECCODES]
    data = b"".join(messages)
    fast, decoded = values(data, True)
    reference, by_eccodes = values(data, False)
    assert decoded == len(messages) - 1  # it did not fall back
    assert by_eccodes == 0
    assert fast == reference


@pytest.mark.parametrize("bits", range(1, 33))
def test_integers_of_every_width(bits):
    """Without scaling the values are the packed integers, on every platform."""
    rng = random.Random(bits)
    integers = [2**bits - 1, 0, *(rng.getrandbits(bits) for _ in range(POINTS[2] - 2))]
    message = grib2(integers, bits, 0.0, 0, 0)
    (decoded,), count = values(message + message, True)
    assert count == 1
    assert decoded == [struct.unpack("<q", struct.pack("<d", x))[0] for x in integers]


@pytest.mark.parametrize("name", [
    "norway.grb", "missing_values.grib", "multi_version_multi_grids.grib", "lambert_mixed_regular.grib",
    "other_grids_small.grib2", "wind_polar_stereo_grid_relative.grib2", "windows_masked.grib2", "ecmwfaifs0h.grib",
    "rate_parameters.grib2", "gep01.t00z.pgrb2a.0p50.f003",
])
def test_files_do_not_change(name):
    path = str(HERE / name)
    tables = {}
    for fast in (True, False):
        _core._setFastDecode(fast)
        whole = [m.get_data() for m in GribReader(path)]
        corner = pa.table({"lat": whole[0]["Latitudes"][:50], "lon": whole[0]["Longitudes"][:50]})
        located = [m.get_data_with_locations() for m in GribReader(path).with_locations(corner)]
        tables[fast] = whole + located
    assert len(tables[True]) == len(tables[False])
    for a, b in zip(tables[True], tables[False]):
        assert a.equals(b)


def complex_grib2(rng, integers, order, reference=0.0, binary=0, decimal=0, mask=None):
    """Complex packing (template 5.2), or with differences of the given order (5.3), in groups of random lengths."""
    n = len(integers)
    stored, bias = list(integers), 0
    if order:
        differences = [0] * order
        for i in range(order, n):
            before = integers[i - 1] if order == 1 else 2 * integers[i - 1] - integers[i - 2]
            differences.append(integers[i] - before)
        bias = min(differences[order:], default=0)
        stored = [0] * order + [x - bias for x in differences[order:]]
    increment, shortest = rng.randint(1, 3), rng.randint(1, 3)
    lengths = []
    while sum(lengths) < n:
        lengths.append(min(shortest + increment * rng.randint(0, 3), n - sum(lengths)))
    last = lengths[-1]
    groups, at = [], 0
    for length in lengths:
        groups.append(stored[at:at + length])
        at += length
    references = [min(g) for g in groups]
    widths = [(max(g) - min(g)).bit_length() + rng.choice((0, 0, 1)) for g in groups]
    bits = max(1, max(references).bit_length())
    narrowest = min(widths)
    width_bits = (max(widths) - narrowest).bit_length()
    length_bits = 2
    data = b""
    if order:
        octets = max(1, *((abs(x).bit_length() + 8) // 8 for x in (*integers[:order], bias)))
        for x in integers[:order]:
            data += x.to_bytes(octets, "big")
        data += (abs(bias) | (1 << 8 * octets - 1 if bias < 0 else 0)).to_bytes(octets, "big")
    data += pack(references, bits)[0] + pack([w - narrowest for w in widths], width_bits)[0]
    data += pack([(x - shortest) // increment for x in lengths[:-1]] + [0], length_bits)[0]
    values = "".join(format(x - low, f"0{w}b") for g, low, w in zip(groups, references, widths) if w for x in g)
    data += pack([int(b) for b in values], 1)[0]
    representation = struct.pack(">HHf", 0, 2 + bool(order), reference)[2:] + sign_magnitude(binary) + sign_magnitude(decimal)
    representation += bytes([bits, 0, 1, 0]) + bytes(8) + struct.pack(">IBBIBIB", len(groups), narrowest, width_bits, shortest, increment, last, length_bits)
    if order:
        representation += bytes([order, octets])
    representation = struct.pack(">IBI", 9 + len(representation), 5, n) + representation
    return grib2_message(representation, data, mask)


def random_field(rng, order, masked, bits=16):
    """A complex packed message, its mask and its integers."""
    mask = [int(rng.random() < 0.6) for _ in range(POINTS[2])] if masked else None
    if mask is not None:
        mask[:3] = 1, 0, 1
    integers = [rng.choice((0, 2**bits - 1, rng.getrandbits(rng.randint(1, bits)))) for _ in range(sum(mask) if mask else POINTS[2])]
    return mask, integers


@pytest.mark.parametrize("masked", [False, True], ids=["plain", "bitmap"])
@pytest.mark.parametrize("order", [0, 1, 2])
def test_points_of_complex_packing(order, masked):
    """Without scaling the values are the packed integers, whichever points are asked for, in any order."""
    rng = random.Random(10 * order + masked)
    for _ in range(300):
        mask, integers = random_field(rng, order, masked)
        message = complex_grib2(rng, integers, order, mask=mask)
        left = iter(integers)
        field = [float(next(left)) if bit else 9999.0 for bit in (mask or [1] * POINTS[2])]
        points = [rng.randrange(POINTS[2]) for _ in range(rng.randint(1, 30))]
        assert _core._decodeAt(message, POINTS[2], points) == [field[i] for i in points]
        assert not _core._fastDecodes(message, POINTS[2])  # whole fields are left to ecCodes


def located_values(data, mode, fast=True):
    """The bits at every grid point, some of them twice, in a shuffled order, of every message; and how many our decoder read.
    `mode`: see `_setValueExtractionMode`."""
    _core._setFastDecode(fast)
    _core._setValueExtractionMode(mode)
    grid = next(iter(GribReader.from_bytes(data))).get_data()
    rows = list(range(grid.num_rows)) + [3, 3, 7]
    random.Random(0).shuffle(rows)
    locations = pa.table({"lat": grid["Latitudes"], "lon": grid["Longitudes"]}).take(rows)
    before = _core._fastDecodeCount()
    out = []
    for message in GribReader.from_bytes(data).with_locations(locations):
        out.append(message.get_data_with_locations()["value"].combine_chunks().view(pa.int64()))
    return out, _core._fastDecodeCount() - before


@pytest.mark.parametrize("masked", [False, True], ids=["plain", "bitmap"])
@pytest.mark.parametrize("packing", ["simple", "constant", 0, 1, 2], ids=lambda p: f"order{p}" if isinstance(p, int) else p)
def test_points_have_the_bits_of_eccodes(packing, masked):
    rng = random.Random(f"{packing}{masked}")
    messages = []
    for _ in range(100):
        mask, integers = random_field(rng, packing, masked)
        scale = rng.uniform(-1e4, 1e4), rng.randint(-40, 20), rng.randint(-12, 12)
        if packing == "constant":
            messages.append(grib2([0] * len(integers), 0, *scale, mask))
        elif packing == "simple":
            messages.append(grib2(integers, 16, *scale, mask))
        else:
            messages.append(complex_grib2(rng, integers, packing, *scale, mask))
    data = b"".join(messages)
    ours, decoded = located_values(data, 0)
    assert decoded == len(messages)  # it did not fall back
    reference, by_eccodes = located_values(data, 2, fast=False)
    assert by_eccodes == 0
    assert ours == reference


def test_points_of_grib1():
    rng = random.Random(3)
    data = b"".join(random_message(rng, 1, bits, bits % 2 == 0) for bits in range(1, 25))
    ours, decoded = located_values(data, 0)
    assert decoded == 24
    assert ours == located_values(data, 2, fast=False)[0]


@pytest.mark.parametrize("name, decoded", [("gep01.t00z.pgrb2a.0p50.f003", 85), ("ecmwfaifs0h.grib", 0)], ids=["complex", "ccsds"])
def test_points_of_files(name, decoded):
    data = (HERE / name).read_bytes()
    ours, count = located_values(data, 0)
    assert count == decoded
    assert ours == located_values(data, 2, fast=False)[0]


def test_points_outside_the_field_are_refused():
    rng = random.Random(4)
    for message in (grib2(list(range(20)), 8, 0.0, 0, 0), complex_grib2(rng, list(range(20)), 2)):
        assert _core._decodeAt(message, 20, [19, 0]) == [19.0, 0.0]
        for points in ([], [20], [0, -1]):
            assert _core._decodeAt(message, 20, points) is None
        assert _core._decodeAt(message, 21, [0]) is None  # another number of points


def test_missing_values_in_the_data_are_left_to_eccodes():
    message = bytearray(complex_grib2(random.Random(5), list(range(20)), 0))
    at = message.index(struct.pack(">BIH", 5, 20, 2)) - 4
    assert _core._decodeAt(bytes(message), 20, [1]) == [1.0]
    message[at + 22] = 1
    assert _core._decodeAt(bytes(message), 20, [1]) is None


@pytest.mark.parametrize("packing", ["simple", 0, 1, 2], ids=lambda p: f"order{p}" if isinstance(p, int) else p)
def test_damaged_points_behave_as_with_eccodes(packing):
    """As test_damaged_messages_behave_as_with_eccodes: what it takes has the values of ecCodes."""
    rng = random.Random(f"damaged{packing}")
    _, integers = random_field(rng, 0, False)
    first = grib2(integers, 16, 0.0, 0, 0)
    taken = 0
    for i in range(1000):
        mask, integers = random_field(rng, packing, i % 2 == 1)
        message = grib2(integers, 16, 1.5, 2, 1, mask) if packing == "simple" else complex_grib2(rng, integers, packing, 1.5, 2, 1, mask)
        start = len(first) - 4 - 45 - 6 - 21  # section 5: the sections before it are those of `first`
        damaged = bytearray(message)
        for _ in range(rng.randint(1, 3)):
            damaged[rng.randrange(start, len(damaged) - 4)] = rng.randrange(256)
        if _core._decodeAt(bytes(damaged), POINTS[2], list(range(POINTS[2]))) is None:
            continue
        if ctypes.sizeof(ctypes.c_long) == 4:  # (ecCodes has other values there for integers of over 31 bits)
            continue
        taken += 1
        data = first + bytes(damaged)
        assert located_values(data, 0)[0] == located_values(data, 2, fast=False)[0], bytes(damaged).hex()
    assert taken > 100 or ctypes.sizeof(ctypes.c_long) == 4


def test_locations_use_the_decoder_from_the_first_message():
    rng = random.Random(5)
    data = random_message(rng, 2, 12, False)
    table = next(iter(GribReader.from_bytes(data))).get_data()
    locations = pa.table({"lat": table["Latitudes"], "lon": table["Longitudes"]})
    results = {}
    for fast in (True, False):
        _core._setFastDecode(fast)
        before = _core._fastDecodeCount()
        (message,) = GribReader.from_bytes(data).with_locations(locations)
        results[fast] = message.get_data_with_locations()
        assert (_core._fastDecodeCount() > before) == fast
    assert results[True].equals(results[False])


@pytest.mark.parametrize("name", ["ecmwfaifs0h.grib", "gep01.t00z.pgrb2a.0p50.f003"], ids=["ccsds", "complex"])
def test_other_packings_are_left_to_eccodes(name):
    data = (HERE / name).read_bytes()
    _, decoded = values(data + data, True)
    assert decoded == 0


def width(message, edition, start):
    """The bits per value, `start` being the end of the grid definition (GRIB1) or the start of section 5 (GRIB2)."""
    if edition == 2:
        return message[start + 19]
    if message[8 + 7] & 0x40:
        start += int.from_bytes(message[start:start + 3], "big")
    return message[start + 10]


def outcome(data, fast):
    try:
        return values(data, fast)[0]
    except Exception as e:
        return type(e).__name__


@pytest.mark.parametrize("edition", [1, 2])
def test_damaged_messages_behave_as_with_eccodes(edition):
    """Damage in the sections of the values: the decoder never crashes, and what it takes ecCodes decodes the same. What it
    leaves is not given to ecCodes, which reads past its buffers if a bitmap has more points than there are values."""
    rng = random.Random(edition)
    first = random_message(rng, edition, 8, True)
    # past the grid definition, so both messages keep the same grid
    start = 8 + int.from_bytes(first[8:11], "big") + 32 if edition == 1 else first.index(struct.pack(">IB", 21, 5))
    taken = 0
    for _ in range(1000):
        damaged = bytearray(random_message(rng, edition, rng.randint(1, 32), rng.random() < 0.5))
        for _ in range(rng.randint(1, 3)):
            damaged[rng.randrange(start, min(len(damaged) - 4, start + 45))] = rng.randrange(256)
        if _core._fastDecodes(bytes(damaged), POINTS[edition]) and width(damaged, edition, start) not in WRONG_IN_ECCODES:
            taken += 1
            data = first + bytes(damaged)
            assert outcome(data, True) == outcome(data, False), bytes(damaged).hex()
    assert 100 < taken < 900
