"""The headers of the messages of a remote GRIB file, fetched without their data.

The index file next to a GRIB file (``.idx``, ``.index``) gives the offset of every message. What a message holds is read
from the message itself and not from the index: the names there are others than those of ecCodes (``TMP`` is ``2t``, ``t`` or
``avg_t``), and a wrong translation would silently lose rows. The sections before the data take some 200 bytes, and
`without_data` makes a message of them which ecCodes reads like the whole one, except for its values.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence

from ._remote import RangeRequestError

#: The bytes fetched of every message: the header of most, a long one (a reduced grid) takes a second request
HEAD = 512

#: The keys which depend on the data, or on the place of the message in the file: a header does not have them
DATA_KEYS = frozenset(
    {
        "average", "avg", "max", "maximum", "min", "minimum", "standardDeviation", "skewness", "kurtosis", "isConstant",
        "const", "values", "codedValues", "packedValues", "numberOfMissing", "numberOfCodedValues", "getNumberOfValues",
        "bitmapPresent", "bitMapIndicator", "bitmap", "totalLength", "offset", "referenceValue", "binaryScaleFactor",
        "bitsPerValue", "packingType", "latLonValues", "dataLength",
    }
)  # fmt: skip


def depends_on_data(key: str) -> bool:
    key = key.partition(":")[0]
    return key in DATA_KEYS or key.startswith(("md5", "section", "offset"))


def _int(data: bytes, start: int, length: int) -> int:
    return int.from_bytes(data[start : start + length], "big")


def header_length(head: bytes) -> int:
    """The length of the sections before the bitmap and the data of the message ``head`` is the start of. If it is more
    than ``len(head)``, it is how much is needed to tell, or to hold them."""
    if len(head) < 16:
        return 16
    if head[:4] != b"GRIB" or head[7] not in (1, 2):
        raise ValueError("not a GRIB message")
    if head[7] == 1:
        end = 8 + _int(head, 8, 3)
        if head[8 + 7] & 0x80:  # there is a grid section
            if len(head) < end + 3:
                return end + 3
            end += _int(head, end, 3)
        return end
    end = 16
    while True:
        if len(head) < end + 5:
            return end + 5
        length, section = _int(head, end, 4), head[end + 4]
        if section >= 6 or head[end : end + 4] == b"7777":
            return end
        if length < 5:
            raise ValueError("not a GRIB message")
        end += length


def without_data(header: bytes) -> bytes:
    """A message with the sections of ``header`` (up to its `header_length`) and no data."""
    if header[7] == 1:
        product = bytearray(header[8:])
        product[7] &= ~0x40 & 0xFF  # no bitmap section
        body = bytes(product) + bytes([0, 0, 12, 0x08, 0, 0, 0, 0, 0, 0, 0, 0]) + b"7777"
        return b"GRIB" + (8 + len(body)).to_bytes(3, "big") + b"\x01" + body
    body = header[16:] + bytes([0, 0, 0, 6, 6, 255]) + bytes([0, 0, 0, 5, 7]) + b"7777"
    return header[:8] + (16 + len(body)).to_bytes(8, "big") + body


def message_length(header: bytes) -> int | None:
    """The length of the whole message; None if the header does not tell (GRIB1 messages over 8 MB)."""
    if header[7] == 2:
        return _int(header, 8, 8)
    length = _int(header, 4, 3)
    return None if length & 0x800000 else length


def fetch_headers(
    get: Callable[[int, int | None], bytes],
    spans: Sequence[tuple[int, int | None]],
    fetch_all: Callable[[Callable[[tuple[int, int | None]], bytes], Sequence[tuple[int, int | None]]], list[bytes]],
    name: str,
) -> list[bytes]:
    """The header of the message at each ``(offset, length)``. ``get`` reads a range, or what there is of it, and ``fetch_all`` maps over them."""

    def header(span: tuple[int, int | None]) -> bytes:
        offset, length = span
        size = HEAD
        while True:
            asked = size if length is None else min(size, length)
            head = get(offset, asked)
            try:
                needed = header_length(head)
            except ValueError:
                raise RangeRequestError(f"{name}: no GRIB message at offset {offset}, which its index gives") from None
            if needed <= len(head):
                return head[:needed]
            if len(head) < asked or asked == length:
                raise RangeRequestError(f"{name}: the message at offset {offset} is cut short, by the file or its index")
            size = max(needed, 2 * size)

    return fetch_all(header, spans)
