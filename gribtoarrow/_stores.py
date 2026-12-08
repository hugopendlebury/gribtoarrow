"""The I/O layer of the Zarr reader: key/value stores read through whole objects and byte ranges.

Pure Python and standard library only. ``fsspec`` is used by :class:`FsspecStore` when it is installed, never required.
A store maps a ``/`` separated key (``"t2m/.zarray"``, ``"t2m/0.0.1"``, ``"t2m/c/0/0/1"``) to bytes. Dimension
separators (``.`` or ``/``) are part of the key the caller builds, so every store handles both transparently.
"""

from __future__ import annotations

import json
import os
import threading
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Protocol, runtime_checkable
from urllib.parse import quote, urlencode, urlsplit

from ._remote import RangeRequestError

__all__ = [
    "FsspecStore",
    "HttpStore",
    "LocalStore",
    "Store",
    "StoreStats",
    "open_store",
]

#: ``(key, offset, length)``. ``offset=None``: the whole object. ``offset >= 0, length=None``: to the end of the
#: object. ``offset < 0``: the last ``-offset`` bytes (a suffix range, e.g. a v3 shard index; ``length`` is ignored).
StoreRequest = tuple[str, int | None, int | None]

_USER_AGENT = "gribtoarrow"
_DEFAULT_MERGE_GAP = 64 * 1024


def _anonymous_https_url(url: str) -> str:
    """The public HTTPS endpoint of a ``gs://`` or ``s3://`` URL; other URLs are returned unchanged."""
    if url.startswith("gs://"):
        bucket, _, key = url[len("gs://") :].partition("/")
        return f"https://storage.googleapis.com/{bucket}/{key}"
    if url.startswith("s3://"):
        bucket, _, key = url[len("s3://") :].partition("/")
        return f"https://{bucket}.s3.amazonaws.com/{key}"
    return url


class StoreStats:
    """Thread-safe counters: ``requests`` (HTTP attempts / file reads / fsspec calls), ``bytes`` received and
    ``not_found`` (requests answered "missing")."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.requests = 0
        self.bytes = 0
        self.not_found = 0

    def add(self, *, requests: int = 1, nbytes: int = 0, not_found: int = 0) -> None:
        with self._lock:
            self.requests += requests
            self.bytes += nbytes
            self.not_found += not_found

    def reset(self) -> None:
        with self._lock:
            self.requests = self.bytes = self.not_found = 0

    def __repr__(self) -> str:
        return f"StoreStats(requests={self.requests}, bytes={self.bytes}, not_found={self.not_found})"


@runtime_checkable
class Store(Protocol):
    """A read-only key/value store. Missing keys are ``None`` (a missing Zarr chunk means "fill value")."""

    stats: StoreStats

    def get(self, key: str) -> bytes | None: ...

    def get_range(self, key: str, offset: int, length: int | None = None) -> bytes: ...

    def get_many(self, requests: Sequence[StoreRequest]) -> list[bytes | None]: ...

    def size(self, key: str) -> int | None: ...

    def list_prefix(self, prefix: str) -> list[str]: ...


def _check_range(offset: int, length: int | None) -> None:
    if length is not None and length < 0:
        raise ValueError(f"Invalid byte range (offset={offset}, length={length})")


def _clean_key(key: str) -> str:
    key = key.lstrip("/")
    if any(part == ".." for part in key.split("/")):
        raise ValueError(f"Invalid store key {key!r}")
    return key


class _BaseStore:
    """``get_many`` for every store: ranges of one key whose gaps are small are merged, units run on a thread pool."""

    stats: StoreStats
    max_workers: int = 16
    merge_gap: int = 0

    def get(self, key: str) -> bytes | None:
        raise NotImplementedError

    def get_range(self, key: str, offset: int, length: int | None = None) -> bytes:
        raise NotImplementedError

    def list_prefix(self, prefix: str) -> list[str]:
        raise NotImplementedError(f"{type(self).__name__} cannot list keys")

    def get_many(self, requests: Sequence[StoreRequest]) -> list[bytes | None]:
        """Fetch many objects / ranges concurrently; the result is in the order of ``requests``.

        Ranges of the same key at most ``merge_gap`` bytes apart (overlapping or touching included) are read with one
        request, and the pieces are cut out of it. A missing key gives ``None``.
        """
        # a unit is (key, offset, length-or-None) to fetch; whole=True when offset is None
        units: dict[tuple[str, int | None, int | None], None] = {}
        plan: list[tuple[str, int | None, int | None]] = []  # per request: unit holding it
        by_key: dict[str, list[int]] = {}
        for i, (key, offset, length) in enumerate(requests):
            key = _clean_key(key)
            if offset is not None:
                _check_range(offset, length)
            plan.append((key, offset, length))
            if offset is not None and offset >= 0 and length is not None and length > 0:
                by_key.setdefault(key, []).append(i)
            else:
                units[(key, offset, None if offset is not None and offset < 0 else length)] = None

        merged_for: dict[int, tuple[str, int, int]] = {}  # request index -> merged (key, start, length)
        for key, indexes in by_key.items():
            indexes.sort(key=lambda i: plan[i][1] or 0)
            current: list[int] = []
            start = end = 0
            groups: list[tuple[int, int, list[int]]] = []
            for i in indexes:
                _, offset, length = plan[i]
                assert offset is not None and length is not None
                if current and offset <= end + self.merge_gap:
                    end = max(end, offset + length)
                    current.append(i)
                else:
                    if current:
                        groups.append((start, end, current))
                    start, end, current = offset, offset + length, [i]
            if current:
                groups.append((start, end, current))
            for g_start, g_end, members in groups:
                units[(key, g_start, g_end - g_start)] = None
                for i in members:
                    merged_for[i] = (key, g_start, g_end - g_start)

        unit_list = list(units)
        results: dict[tuple[str, int | None, int | None], bytes | None] = {}

        def run(unit: tuple[str, int | None, int | None]) -> bytes | None:
            key, offset, length = unit
            if offset is None:
                return self.get(key)
            try:
                return self.get_range(key, offset, length)
            except FileNotFoundError:
                return None

        workers = max(1, min(self.max_workers, len(unit_list)))
        if workers == 1:
            fetched = [run(u) for u in unit_list]
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                fetched = list(pool.map(run, unit_list))
        results = dict(zip(unit_list, fetched))

        out: list[bytes | None] = []
        for i, (key, offset, length) in enumerate(plan):
            if i in merged_for:
                m_key, m_start, m_length = merged_for[i]
                block = results[(m_key, m_start, m_length)]
                if block is None or offset is None or length is None:
                    out.append(None)
                else:
                    out.append(block[offset - m_start : offset - m_start + length])
            elif offset is not None and length == 0:
                out.append(b"")
            else:
                out.append(results[(key, offset, None if offset is not None and offset < 0 else length)])
        return out


class LocalStore(_BaseStore):
    """A directory of files, e.g. a local ``.zarr`` directory store."""

    def __init__(self, root: str | os.PathLike[str], *, max_workers: int = 16, merge_gap: int = 0) -> None:
        self.root = Path(root)
        self.max_workers = max_workers
        self.merge_gap = merge_gap
        self.stats = StoreStats()

    def __repr__(self) -> str:
        return f"LocalStore({str(self.root)!r})"

    def _path(self, key: str) -> Path:
        return self.root / _clean_key(key)

    def get(self, key: str) -> bytes | None:
        try:
            data = self._path(key).read_bytes()
        except (FileNotFoundError, IsADirectoryError, NotADirectoryError):
            self.stats.add(not_found=1)
            return None
        except PermissionError:
            # Windows raises PermissionError, not IsADirectoryError, for open() on a directory
            if not self._path(key).is_dir():
                raise
            self.stats.add(not_found=1)
            return None
        self.stats.add(nbytes=len(data))
        return data

    def get_range(self, key: str, offset: int, length: int | None = None) -> bytes:
        _check_range(offset, length)
        try:
            with self._path(key).open("rb") as f:
                if offset < 0:
                    end = f.seek(0, os.SEEK_END)
                    f.seek(max(0, end + offset))
                    data = f.read()
                else:
                    f.seek(offset)
                    data = f.read() if length is None else f.read(length)
        except (IsADirectoryError, NotADirectoryError):
            raise FileNotFoundError(key) from None
        except PermissionError:
            if not self._path(key).is_dir():  # Windows: open() on a directory
                raise
            raise FileNotFoundError(key) from None
        self.stats.add(nbytes=len(data))
        return data

    def size(self, key: str) -> int | None:
        try:
            return self._path(key).stat().st_size
        except (FileNotFoundError, NotADirectoryError):
            return None

    def list_prefix(self, prefix: str) -> list[str]:
        """Keys (files) whose name starts with ``prefix``, sorted."""
        prefix = prefix.lstrip("/")
        directory, _, _ = prefix.rpartition("/")
        base = self.root / directory if directory else self.root
        found = []
        if base.is_dir():
            for path in base.rglob("*"):
                if path.is_file():
                    key = path.relative_to(self.root).as_posix()
                    if key.startswith(prefix):
                        found.append(key)
        return sorted(found)


def _parse_s3_listing(body: bytes) -> tuple[list[str], str | None]:
    """Keys and the continuation token of a ListObjectsV2 XML response."""
    root = ET.fromstring(body)  # noqa: S314 (a response from the store the user chose)
    keys: list[str] = []
    token = None
    truncated = False
    for element in root.iter():
        tag = element.tag.rpartition("}")[2]
        if tag == "Key" and element.text:
            keys.append(element.text)
        elif tag == "NextContinuationToken":
            token = element.text
        elif tag == "IsTruncated":
            truncated = (element.text or "").lower() == "true"
    return keys, token if truncated else None


def _parse_gcs_listing(body: bytes) -> tuple[list[str], str | None]:
    """Keys and the next page token of a GCS JSON API objects.list response."""
    document = json.loads(body)
    return [item["name"] for item in document.get("items", [])], document.get("nextPageToken")


class HttpStore(_BaseStore):
    """A store behind an HTTP(S) server that supports ``Range`` requests (a public GCS / S3 bucket, a web server).

    ``base_url`` is the URL of the store root; keys are appended to it. A server that ignores ``Range`` (answers 200)
    still works, the bytes are sliced locally. 404 gives ``None``; 5xx, 429 and timeouts are retried with a growing
    pause (``backoff * 2**attempt`` seconds), up to ``retries`` times.
    """

    def __init__(
        self,
        base_url: str,
        *,
        max_workers: int = 16,
        timeout: float = 30.0,
        retries: int = 3,
        backoff: float = 0.25,
        merge_gap: int = _DEFAULT_MERGE_GAP,
    ) -> None:
        if urlsplit(base_url).scheme not in ("http", "https"):
            raise ValueError(f"HttpStore needs an http(s) URL, got {base_url!r}")
        self.base_url = base_url.rstrip("/")
        self.max_workers = max_workers
        self.timeout = timeout
        self.retries = retries
        self.backoff = backoff
        self.merge_gap = merge_gap
        self.stats = StoreStats()

    def __repr__(self) -> str:
        return f"HttpStore({self.base_url!r})"

    def _url(self, key: str) -> str:
        return f"{self.base_url}/{quote(_clean_key(key), safe='/')}"

    def _request(
        self, method: str, key: str, range_header: str | None = None
    ) -> tuple[int, Any, bytes] | None:
        return self._send(method, self._url(key), range_header)

    def _send(
        self, method: str, url: str, range_header: str | None = None
    ) -> tuple[int, Any, bytes] | None:
        """``(status, headers, body)``; ``None`` for 404. 416 is returned as is. Retries transient failures."""
        headers = {"User-Agent": _USER_AGENT}
        if range_header is not None:
            headers["Range"] = range_header
        request = urllib.request.Request(url, headers=headers, method=method)
        error: Exception | None = None
        for attempt in range(self.retries + 1):
            if attempt:
                time.sleep(self.backoff * 2 ** (attempt - 1))
            self.stats.add()
            try:
                with urllib.request.urlopen(request, timeout=self.timeout) as response:  # noqa: S310 (http/https only)
                    body: bytes = response.read() if method != "HEAD" else b""
                    self.stats.add(requests=0, nbytes=len(body))
                    return response.status, response.headers, body
            except urllib.error.HTTPError as e:
                if e.code == 404:
                    self.stats.add(requests=0, not_found=1)
                    return None
                if e.code == 416:
                    return 416, e.headers, b""
                if e.code < 500 and e.code != 429:
                    raise RangeRequestError(f"{url}: HTTP {e.code} {e.reason}") from None
                error = e
            except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
                error = e
        raise RangeRequestError(f"{url}: giving up after {self.retries + 1} attempts: {error}") from error

    def get(self, key: str) -> bytes | None:
        response = self._request("GET", key)
        return None if response is None else response[2]

    def get_range(self, key: str, offset: int, length: int | None = None) -> bytes:
        """``length`` bytes from ``offset``, or to the end; ``offset < 0``: the last ``-offset`` bytes.

        Raises ``FileNotFoundError`` for a missing key. A range past the end of the object gives ``b""``.
        """
        _check_range(offset, length)
        if length == 0:
            return b""
        if offset < 0:
            header = f"bytes=-{-offset}"
        else:
            header = f"bytes={offset}-" if length is None else f"bytes={offset}-{offset + length - 1}"
        response = self._request("GET", key, header)
        if response is None:
            raise FileNotFoundError(self._url(key))
        status, _, body = response
        if status == 416:
            return b""
        if status == 206:
            return body
        if status == 200:  # the server ignored Range: it sent everything
            if offset < 0:
                return body[offset:]
            return body[offset:] if length is None else body[offset : offset + length]
        raise RangeRequestError(f"{self._url(key)}: unexpected HTTP {status} for Range {header}")

    def size(self, key: str) -> int | None:
        response = self._request("HEAD", key)
        if response is None:
            return None
        length = response[1].get("Content-Length")
        if length is not None:
            return int(length)
        return None

    def _listing(self) -> tuple[str, str, str] | None:
        """``(kind, bucket, base prefix)`` for a GCS or S3 endpoint, else ``None``."""
        parts = urlsplit(self.base_url)
        host, path = parts.netloc, parts.path.strip("/")
        if host == "storage.googleapis.com":
            bucket, _, prefix = path.partition("/")
            return "gcs", bucket, prefix
        if host.endswith(".s3.amazonaws.com"):
            return "s3", host.removesuffix(".s3.amazonaws.com"), path
        return None

    def list_prefix(self, prefix: str) -> list[str]:
        """List keys on a public GCS (JSON API) or S3 (ListObjectsV2) bucket; ``NotImplementedError`` elsewhere."""
        listing = self._listing()
        if listing is None:
            raise NotImplementedError(f"Listing is only supported for GCS and S3 endpoints, not {self.base_url}")
        kind, bucket, base = listing
        base_prefix = base.rstrip("/") + "/" if base else ""
        full = base_prefix + prefix.lstrip("/")
        keys: list[str] = []
        token: str | None = None
        while True:
            if kind == "gcs":
                query = {"prefix": full}
                if token:
                    query["pageToken"] = token
                url = f"https://storage.googleapis.com/storage/v1/b/{bucket}/o?{urlencode(query)}"
            else:
                query = {"list-type": "2", "prefix": full}
                if token:
                    query["continuation-token"] = token
                url = f"https://{bucket}.s3.amazonaws.com/?{urlencode(query)}"
            body = self._get_url(url)
            page, token = _parse_gcs_listing(body) if kind == "gcs" else _parse_s3_listing(body)
            keys.extend(k[len(base_prefix) :] for k in page)
            if not token:
                return keys

    def _get_url(self, url: str) -> bytes:
        response = self._send("GET", url)
        if response is None:
            raise FileNotFoundError(url)
        return response[2]


class FsspecStore(_BaseStore):
    """Any fsspec filesystem (s3fs, gcsfs, adlfs ...), for stores which need credentials."""

    def __init__(self, fs: Any, root: str, *, max_workers: int = 16, merge_gap: int = _DEFAULT_MERGE_GAP) -> None:
        self.fs = fs
        self.root = root.rstrip("/")
        self.max_workers = max_workers
        self.merge_gap = merge_gap
        self.stats = StoreStats()

    def __repr__(self) -> str:
        return f"FsspecStore({self.root!r})"

    def _path(self, key: str) -> str:
        return f"{self.root}/{_clean_key(key)}"

    def get(self, key: str) -> bytes | None:
        self.stats.add()
        try:
            data = bytes(self.fs.cat_file(self._path(key)))
        except FileNotFoundError:
            self.stats.add(requests=0, not_found=1)
            return None
        self.stats.add(requests=0, nbytes=len(data))
        return data

    def get_range(self, key: str, offset: int, length: int | None = None) -> bytes:
        _check_range(offset, length)
        if length == 0:
            return b""
        self.stats.add()
        if offset < 0:
            start, end = offset, None
        else:
            start, end = offset, None if length is None else offset + length
        data = bytes(self.fs.cat_file(self._path(key), start=start, end=end))
        self.stats.add(requests=0, nbytes=len(data))
        return data

    def size(self, key: str) -> int | None:
        try:
            return int(self.fs.size(self._path(key)))
        except FileNotFoundError:
            return None

    def list_prefix(self, prefix: str) -> list[str]:
        start = len(self.root) + 1
        found = self.fs.find(self._path(prefix.rpartition("/")[0] or ""), detail=False)
        keys = [str(p)[start:] for p in found if str(p).startswith(self.root + "/")]
        return sorted(k for k in keys if k.startswith(prefix.lstrip("/")))


def open_store(url_or_path: str | os.PathLike[str], storage_options: dict[str, Any] | None = None) -> Store:
    """A store for a local directory, an ``http(s)://`` URL or a ``gs://`` / ``s3://`` URL.

    ``gs://`` and ``s3://`` are read anonymously over their public HTTPS endpoints. With ``storage_options``
    (credentials, endpoints ...) the optional ``fsspec`` package is used instead, and must be installed.
    """
    text = os.fspath(url_or_path)
    if text.startswith("file://"):
        return LocalStore(urlsplit(text).path)
    scheme = urlsplit(text).scheme
    if "://" not in text or len(scheme) <= 1:  # a path, or a Windows drive
        return LocalStore(text)
    if storage_options:
        try:
            import fsspec.core  # ty: ignore[import-not-found]
        except ImportError:
            raise ImportError(f"Reading {text!r} with storage_options needs the optional fsspec package") from None
        fs, path = fsspec.core.url_to_fs(text, **storage_options)
        return FsspecStore(fs, path)
    if scheme in ("http", "https", "gs", "s3"):
        return HttpStore(_anonymous_https_url(text))
    raise ValueError(f"Unsupported store URL {text!r}: expected a path, http(s)://, gs:// or s3://")
