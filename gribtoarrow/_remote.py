"""Fetching byte ranges from local files, file objects, HTTP(S) servers and (optionally) fsspec filesystems.

Pure Python, standard library only. ``fsspec`` is used for other URL schemes (``s3://``, ``gs://`` ...) when it is
installed but is never required.
"""

from __future__ import annotations

import bisect
import http.client
import os
import random
import ssl
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import IO, Any, TypeVar, Union
from urllib.parse import SplitResult, urlsplit

#: A path, an http(s) / fsspec URL, or a seekable binary file object.
RangeSource = Union[str, "os.PathLike[str]", IO[bytes]]

#: ``(offset, length)``. A length of ``None`` means "to the end of the file" (the last message of an index).
ByteRange = tuple[int, int | None]

_USER_AGENT = "gribtoarrow"
_RETRIES = 3
_BUSY_RETRIES = 7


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


_Answer = TypeVar("_Answer")


def _persistently(send: Callable[[], _Answer], what: str, not_found: type[RangeRequestError]) -> _Answer:
    """``send()``, again after a failure which may be transient. A server which asks for fewer requests (429, 503: the
    public bucket of ECMWF often does) gets more attempts, with longer pauses, than one which can't be reached."""
    attempt = 0
    while True:
        attempt += 1
        attempts = _RETRIES
        try:
            return send()
        except urllib.error.HTTPError as e:
            e.close()
            if e.code in (404, 410):
                raise not_found(f"{what}: HTTP {e.code} {e.reason}") from None
            if e.code < 500 and e.code != 429:
                raise RangeRequestError(f"{what}: HTTP {e.code} {e.reason}") from None
            if e.code in (429, 503):
                attempts = _BUSY_RETRIES
            error: Exception = e
        except (urllib.error.URLError, TimeoutError, ConnectionError, http.client.HTTPException) as e:
            error = e
        if attempt >= attempts:
            raise RangeRequestError(f"{what}: giving up after {attempt} attempts: {error}") from error
        time.sleep(min(0.25 * 2 ** (attempt - 1), 4.0) * random.uniform(0.75, 1.25))  # noqa: S311


def _range_header(offset: int, length: int | None) -> str:
    return f"bytes={offset}-" if length is None else f"bytes={offset}-{offset + length - 1}"


def _check_partial(status: int, url: str, header: str) -> None:
    if status != 206:
        raise RangeRequestError(
            f"{url}: expected 206 Partial Content for Range {header} but got {status} "
            "(does the server support range requests?)"
        )


def _fetch_http(url: str, offset: int, length: int | None, timeout: float, exact: bool = True) -> bytes:
    header = _range_header(offset, length)
    request = urllib.request.Request(url, headers={"Range": header, "User-Agent": _USER_AGENT})

    def send() -> bytes:
        with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 (http/https only, checked)
            _check_partial(response.status, url, header)
            data: bytes = response.read()
            return data

    data = _persistently(send, f"{url} for Range {header}", RangeRequestError)
    if exact:
        _check_length(len(data), length, f"{url} Range {header}")
    return data


class RangeClient:
    """Reads many small ranges of remote files: an HTTP connection is used again for the next range, where a new one for
    each costs more than the range itself. Any number of threads may use it."""

    def __init__(self, timeout: float = 30.0) -> None:
        self.timeout = timeout
        self._idle: dict[tuple[str, str], list[http.client.HTTPConnection]] = {}
        self._lock = threading.Lock()
        self._context: ssl.SSLContext | None = None
        self._filesystems: dict[str, tuple[Any, str]] = {}
        #: the hosts read through urllib, which knows proxies and redirects
        self._by_urllib: dict[str, bool] = {}

    def get(self, url: str, offset: int, length: int | None, exact: bool = True) -> bytes:
        """``length`` bytes from ``offset``, or to the end of the file. ``exact=False``: fewer if the file ends before."""
        if not _is_http(url):
            with self._lock:
                if url not in self._filesystems:
                    self._filesystems[url] = _fsspec_filesystem(url, None)
                fs, path = self._filesystems[url]
            data = bytes(fs.cat_file(path, start=offset, end=None if length is None else offset + length))
            if exact:
                _check_length(len(data), length, f"{url} at offset {offset}")
            return data
        parts = urlsplit(url)
        if parts.netloc not in self._by_urllib:  # asked once: it takes a while on macOS
            self._by_urllib[parts.netloc] = self._proxied(parts)
        if self._by_urllib[parts.netloc]:
            return _fetch_http(url, offset, length, self.timeout, exact)
        header = _range_header(offset, length)

        def send() -> bytes | None:
            key = (parts.scheme, parts.netloc)
            with self._lock:
                idle = self._idle.get(key)
                connection = idle.pop() if idle else None
            used = connection is not None
            while True:
                if connection is None:
                    connection = self._connect(parts.scheme, parts.netloc)
                try:
                    target = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
                    connection.request("GET", target, headers={"Range": header, "User-Agent": _USER_AGENT})
                    response = connection.getresponse()
                    if response.status == 200:  # the whole file: do not read it
                        _check_partial(response.status, url, header)
                    data: bytes = response.read()
                    break
                except (ConnectionError, http.client.HTTPException):
                    connection.close()
                    if not used:
                        raise
                    connection, used = None, False  # the server had closed the idle connection: take a new one
                except BaseException:
                    connection.close()
                    raise
            with self._lock:
                self._idle.setdefault(key, []).append(connection)
            if 300 <= response.status < 400:
                return None
            if response.status >= 400:
                raise urllib.error.HTTPError(url, response.status, response.reason, response.headers, None)
            _check_partial(response.status, url, header)
            return data

        answer = _persistently(send, f"{url} for Range {header}", RangeRequestError)
        if answer is None:
            self._by_urllib[parts.netloc] = True
            return _fetch_http(url, offset, length, self.timeout, exact)
        if exact:
            _check_length(len(answer), length, f"{url} Range {header}")
        return answer

    @staticmethod
    def _proxied(parts: SplitResult) -> bool:
        return parts.scheme in urllib.request.getproxies() and not urllib.request.proxy_bypass(parts.hostname or "")

    def _connect(self, scheme: str, netloc: str) -> http.client.HTTPConnection:
        if scheme == "http":
            return http.client.HTTPConnection(netloc, timeout=self.timeout)
        with self._lock:
            if self._context is None:
                self._context = ssl.create_default_context()
        return http.client.HTTPSConnection(netloc, timeout=self.timeout, context=self._context)

    def close(self) -> None:
        """Closes the idle connections. The client can still be used."""
        with self._lock:
            connections = [connection for idle in self._idle.values() for connection in idle]
            self._idle.clear()
        for connection in connections:
            connection.close()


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

        def send() -> bytes:
            with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310
                data: bytes = response.read()
                return data

        return _persistently(send, text, _NotFoundError)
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
