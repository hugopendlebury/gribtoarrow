"""Fetching byte ranges from local files, file objects, HTTP(S) servers and (optionally) fsspec filesystems.

Pure Python, standard library only. ``fsspec`` is used for other URL schemes (``s3://``, ``gs://`` ...) when it is
installed but is never required.
"""

from __future__ import annotations

import bisect
import os
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import IO, Any, Union
from urllib.parse import urlsplit

#: A path, an http(s) / fsspec URL, or a seekable binary file object.
RangeSource = Union[str, "os.PathLike[str]", IO[bytes]]

#: ``(offset, length)``. A length of ``None`` means "to the end of the file" (the last message of an index).
ByteRange = tuple[int, int | None]

_USER_AGENT = "gribtoarrow"
_RETRIES = 3


class RangeRequestError(OSError):
    """A byte range could not be fetched (the server answered something other than 206 Partial Content, ...)."""


class _NotFoundError(RangeRequestError, FileNotFoundError):
    """The server answered 404 or 410: the file doesn't exist (as opposed to a failure that may be transient)."""


def merge_ranges(ranges: Sequence[ByteRange]) -> list[ByteRange]:
    """Sort ranges and merge those which touch or overlap, so the fewest possible requests are needed.

    A range with a length of ``None`` extends to the end of the file and absorbs everything after it.
    """
    spans: list[tuple[int, float]] = sorted(
        (offset, float("inf") if length is None else offset + length) for offset, length in ranges
    )
    merged: list[tuple[int, float]] = []
    for start, end in spans:
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    return [(start, None if end == float("inf") else int(end) - start) for start, end in merged]


def _validate(ranges: Sequence[ByteRange]) -> None:
    for offset, length in ranges:
        if offset < 0 or (length is not None and length <= 0):
            raise ValueError(f"Invalid byte range (offset={offset}, length={length})")


def _check_length(got: int, length: int | None, what: str) -> None:
    if length is not None and got != length:
        raise RangeRequestError(f"{what}: expected {length} bytes, got {got}")


def _fetch_http(url: str, offset: int, length: int | None, timeout: float) -> bytes:
    header = f"bytes={offset}-" if length is None else f"bytes={offset}-{offset + length - 1}"
    request = urllib.request.Request(url, headers={"Range": header, "User-Agent": _USER_AGENT})
    error: Exception | None = None
    for attempt in range(_RETRIES):
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 (http/https only, checked)
                if response.status != 206:
                    raise RangeRequestError(
                        f"{url}: expected 206 Partial Content for Range {header} but got {response.status} "
                        "(does the server support range requests?)"
                    )
                data: bytes = response.read()
            _check_length(len(data), length, f"{url} Range {header}")
            return data
        except urllib.error.HTTPError as e:
            if e.code < 500:
                raise RangeRequestError(f"{url}: HTTP {e.code} {e.reason} for Range {header}") from None
            error = e
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            error = e
        time.sleep(0.25 * 2**attempt)
    raise RangeRequestError(f"{url}: giving up on Range {header} after {_RETRIES} attempts: {error}") from error


def _fetch_path(path: str, offset: int, length: int | None) -> bytes:
    with open(path, "rb") as f:
        f.seek(offset)
        data = f.read() if length is None else f.read(length)
    _check_length(len(data), length, f"{path} at offset {offset}")
    return data


def _is_http(url: str) -> bool:
    return urlsplit(url).scheme in ("http", "https")


def _is_other_url(text: str) -> bool:
    scheme = urlsplit(text).scheme
    # a one letter scheme is a Windows drive
    return "://" in text and len(scheme) > 1 and scheme not in ("http", "https", "file")


def _local_path(source: str) -> str:
    return urlsplit(source).path if source.startswith("file://") else source


def _fsspec_filesystem(url: str, storage_options: dict[str, Any] | None) -> tuple[Any, str]:
    try:
        import fsspec.core  # ty: ignore[import-not-found]
    except ImportError:
        raise ImportError(
            f"Reading {url!r} needs the optional fsspec package (and the filesystem for its scheme, e.g. s3fs)"
        ) from None
    options = dict(storage_options or {})
    if url.startswith(("s3://", "s3a://")):
        options.setdefault("anon", True)  # public buckets (NOAA open data) by default
    return fsspec.core.url_to_fs(url, **options)


def read_bytes(
    source: str | os.PathLike[str], *, timeout: float = 30.0, storage_options: dict[str, Any] | None = None
) -> bytes:
    """Read a whole small file (e.g. an index) from a path, an http(s) URL or an fsspec URL."""
    text = os.fspath(source)
    if _is_http(text):
        request = urllib.request.Request(text, headers={"User-Agent": _USER_AGENT})
        error: Exception | None = None
        for attempt in range(_RETRIES):
            try:
                with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310
                    data: bytes = response.read()
                    return data
            except urllib.error.HTTPError as e:
                if e.code in (404, 410):
                    raise _NotFoundError(f"{text}: HTTP {e.code} {e.reason}") from None
                if e.code < 500:
                    raise RangeRequestError(f"{text}: HTTP {e.code} {e.reason}") from None
                error = e
            except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
                error = e
            time.sleep(0.25 * 2**attempt)
        raise RangeRequestError(f"{text}: giving up after {_RETRIES} attempts: {error}") from None
    if _is_other_url(text):
        fs, path = _fsspec_filesystem(text, storage_options)
        return bytes(fs.cat_file(path))
    with open(_local_path(text), "rb") as f:
        return f.read()


def fetch_ranges(
    source: RangeSource,
    ranges: Sequence[ByteRange],
    *,
    max_workers: int = 8,
    timeout: float = 30.0,
    storage_options: dict[str, Any] | None = None,
) -> bytes:
    """Fetch ``ranges`` of ``source`` and concatenate them in the order given.

    Touching or overlapping ranges are merged into a single read; the distinct reads run on a thread pool.
    """
    _validate(ranges)
    if not ranges:
        return b""
    merged = merge_ranges(ranges)
    workers = max(1, min(max_workers, len(merged)))

    if hasattr(source, "read") and hasattr(source, "seek"):
        stream: IO[bytes] = source  # ty: ignore[invalid-assignment]
        lock = threading.Lock()

        def fetch(offset: int, length: int | None) -> bytes:
            with lock:
                stream.seek(offset)
                data = stream.read() if length is None else stream.read(length)
            _check_length(len(data), length, f"file object at offset {offset}")
            return data

        workers = 1
    else:
        text = os.fspath(source)
        if _is_http(text):

            def fetch(offset: int, length: int | None) -> bytes:
                return _fetch_http(text, offset, length, timeout)

        elif _is_other_url(text):
            fs, fs_path = _fsspec_filesystem(text, storage_options)

            def fetch(offset: int, length: int | None) -> bytes:
                data = bytes(fs.cat_file(fs_path, start=offset, end=None if length is None else offset + length))
                _check_length(len(data), length, f"{text} at offset {offset}")
                return data

        else:
            path = _local_path(text)

            def fetch(offset: int, length: int | None) -> bytes:
                return _fetch_path(path, offset, length)

    if workers == 1:
        blocks = [fetch(offset, length) for offset, length in merged]
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            blocks = list(pool.map(lambda r: fetch(*r), merged))

    # cut every requested range out of the merged block that holds it, in the requested order
    starts = [offset for offset, _ in merged]
    pieces: list[bytes] = []
    for offset, length in ranges:
        i = bisect.bisect_right(starts, offset) - 1
        relative = offset - starts[i]
        pieces.append(blocks[i][relative:] if length is None else blocks[i][relative : relative + length])
    return b"".join(pieces)
