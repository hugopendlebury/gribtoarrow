"""`gribtoarrow.open`: one entry point for GRIB files, GRIB bytes and, later, Zarr stores.

The dispatch rules are in ``docs/plans/zarr.md`` section 4. Zarr is not implemented yet, so a Zarr source raises
``NotImplementedError``.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from ._api import FieldReader
from ._reader import GribReader

_FORMATS = ("grib", "zarr")
_GRIB_SUFFIXES = (".grib", ".grb", ".grib2", ".grb2", ".grib1")
_ZARR_MARKERS = (".zmetadata", ".zgroup", ".zarray", "zarr.json")
_URL_PREFIXES = ("http://", "https://", "gs://", "s3://")
_ZARR_NOT_IMPLEMENTED = "Zarr support is coming; see docs/plans/zarr.md"


def _anonymous_https_url(url: str) -> str:
    """The public HTTPS endpoint of a ``gs://`` or ``s3://`` URL; other URLs are returned unchanged."""
    if url.startswith("gs://"):
        bucket, _, key = url[len("gs://") :].partition("/")
        return f"https://storage.googleapis.com/{bucket}/{key}"
    if url.startswith("s3://"):
        bucket, _, key = url[len("s3://") :].partition("/")
        return f"https://{bucket}.s3.amazonaws.com/{key}"
    return url


def _is_zarr_url(url: str) -> bool:
    segments = urlsplit(url).path.split("/")
    if any(segment.endswith(".zarr") for segment in segments):
        return True
    return segments[-1] in ("zarr.json", ".zmetadata")


def _is_zarr_path(path: Path) -> bool:
    if path.name.endswith(".zarr"):
        return True
    return path.is_dir() and any((path / marker).exists() for marker in _ZARR_MARKERS)


def _is_grib_file(path: Path) -> bool:
    if path.suffix.lower() in _GRIB_SUFFIXES:
        return True
    if not path.is_file():
        return False
    with path.open("rb") as handle:
        return handle.read(4) == b"GRIB"


def _no_kwargs(kwargs: dict[str, Any], what: str) -> None:
    if kwargs:
        names = ", ".join(sorted(kwargs))
        raise TypeError(f"open() of {what} takes no keyword arguments, got: {names}")


def open(  # noqa: A001 - the public name, shadowing the builtin in this module only
    source: str | os.PathLike[str] | bytes | bytearray | memoryview,
    *,
    format: str | None = None,  # noqa: A002 - part of the public signature
    **kwargs: Any,
) -> FieldReader[Any]:
    """
    Open GRIB data, or (later) a Zarr store, behind the common `FieldReader` interface.

    Parameters
    ----------
    source : str, os.PathLike, bytes, bytearray or memoryview
        * bytes-like: GRIB messages held in memory (see `GribReader.from_bytes`).
        * a local path: a directory with Zarr metadata (``.zmetadata``, ``.zgroup``, ``.zarray`` or ``zarr.json``) or
          a name ending in ``.zarr`` is Zarr; a file starting with ``GRIB`` or with a GRIB suffix (``.grib``,
          ``.grb``, ``.grib2``, ``.grb2``, ``.grib1``) is GRIB.
        * an ``http://``, ``https://``, ``gs://`` or ``s3://`` URL: a path with a ``.zarr`` segment, or ending in
          ``zarr.json`` / ``.zmetadata``, is Zarr; anything else is GRIB, read through the ``.idx`` next to it
          (`GribReader.from_url`). ``gs://`` and ``s3://`` are read from their public HTTPS endpoints.
    format : {"grib", "zarr"}, optional
        Forces the format and skips the detection above.
    **kwargs
        Passed to `GribReader.from_url` for a GRIB URL (``index``, ``where``, ``max_workers``, ``timeout``,
        ``storage_options``). Other sources take no keyword arguments.

    Returns
    -------
    FieldReader
        A `GribReader` for GRIB sources. It iterates `Field` objects and supports ``where``, ``map``, ``to_table``
        and ``to_parquet``.

    Raises
    ------
    ValueError
        If ``format`` is not "grib" or "zarr", or the format of a local path can't be told apart.
    TypeError
        If keyword arguments are given for a source that takes none.
    NotImplementedError
        For Zarr sources, which are not supported yet.

    Examples
    --------
    >>> reader = gribtoarrow.open("forecast.grib2").where(variable="2t")  # doctest: +SKIP
    >>> table = reader.to_table()  # doctest: +SKIP
    """
    if format is not None and format not in _FORMATS:
        raise ValueError(f"format must be 'grib' or 'zarr', got {format!r}")

    if isinstance(source, (bytes, bytearray, memoryview)):
        if format == "zarr":
            raise NotImplementedError(_ZARR_NOT_IMPLEMENTED)
        _no_kwargs(kwargs, "bytes")
        return GribReader.from_bytes(source)

    location = os.fspath(source)
    if isinstance(location, bytes):
        raise TypeError("open() takes str or path-like sources, not bytes paths")

    if location.startswith(_URL_PREFIXES):
        if format == "zarr" or (format is None and _is_zarr_url(location)):
            raise NotImplementedError(_ZARR_NOT_IMPLEMENTED)
        return GribReader.from_url(_anonymous_https_url(location), **kwargs)

    path = Path(location)
    if format == "zarr" or (format is None and _is_zarr_path(path)):
        raise NotImplementedError(_ZARR_NOT_IMPLEMENTED)
    if format is None and not _is_grib_file(path):
        raise ValueError(
            f"Cannot tell the format of {location!r}: it is neither a Zarr directory (a name ending in .zarr, or "
            "one with .zmetadata / .zgroup / .zarray / zarr.json) nor a GRIB file (a GRIB suffix or GRIB magic). "
            "Pass format='grib' or format='zarr' to choose."
        )
    _no_kwargs(kwargs, "a local GRIB file")
    return GribReader(location)
