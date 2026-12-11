"""`gribtoarrow.open`: one entry point for GRIB files, GRIB bytes and Zarr stores.

The dispatch rules are in ``docs/plans/zarr.md`` section 4.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from ._longitudes import Longitudes
from ._missing import Missing
from ._names import ColumnNames
from ._reader import GribReader
from ._stores import _anonymous_https_url
from ._summary import Summary
from ._zarr import ZarrReader

_FORMATS = ("grib", "zarr")
_GRIB_SUFFIXES = (".grib", ".grb", ".grib2", ".grb2", ".grib1")
_ZARR_MARKERS = (".zmetadata", ".zgroup", ".zarray", "zarr.json")
_ZARR_DOCUMENTS = ("/zarr.json", "/.zmetadata")
_URL_PREFIXES = ("http://", "https://", "gs://", "s3://")


def _is_zarr_url(url: str) -> bool:
    segments = urlsplit(url).path.split("/")
    if any(segment.endswith(".zarr") for segment in segments):
        return True
    return segments[-1] in ("zarr.json", ".zmetadata")


def _zarr_store_url(url: str) -> str:
    """The store root of a URL that names a metadata file inside the store (``.../store.zarr/zarr.json``)."""
    for document in _ZARR_DOCUMENTS:
        if url.endswith(document):
            return url[: -len(document)]
    return url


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
    longitudes: Longitudes | None = None,
    names: ColumnNames | None = None,
    missing: Missing | None = None,
    **kwargs: Any,
) -> GribReader | ZarrReader:
    """
    Open GRIB data or a Zarr store behind the common `FieldReader` interface.

    Parameters
    ----------
    source : str, os.PathLike, bytes, bytearray or memoryview
        * bytes-like: GRIB messages held in memory (see `GribReader.from_bytes`).
        * a local path: a directory with Zarr metadata (``.zmetadata``, ``.zgroup``, ``.zarray`` or ``zarr.json``) or
          a name ending in ``.zarr`` is Zarr; a file starting with ``GRIB`` or with a GRIB suffix (``.grib``,
          ``.grb``, ``.grib2``, ``.grb2``, ``.grib1``) is GRIB.
        * an ``http://``, ``https://``, ``gs://`` or ``s3://`` URL: a path with a ``.zarr`` segment, or ending in
          ``zarr.json`` / ``.zmetadata``, is Zarr; anything else is GRIB, read through the ``.idx`` next to it
          (`GribReader.from_url`). ``gs://`` and ``s3://`` are read from their public HTTPS endpoints. A Zarr URL
          ending in ``/zarr.json`` or ``/.zmetadata`` is opened at the store root.
    format : {"grib", "zarr"}, optional
        Forces the format and skips the detection above. ``format="zarr"`` also opens a directory whose name does
        not end in ``.zarr`` and a URL without a Zarr-looking path. Bytes cannot be Zarr.
    longitudes : {"normalised", "file", "both"}, optional
        The longitudes of the output of the reader and everything made from it (see `gribtoarrow.get_defaults` for
        where the default comes from).
    names : {"legacy", "v1"}, optional
        The column names of the output of the reader, as ``longitudes``.
    missing : {"null", "file"} or float, optional
        What a point missing under a GRIB bitmap holds in the tables of the reader, as ``longitudes``: null (the
        default), the field's own marker (``"file"``) or a number.
    **kwargs
        For a GRIB URL, passed to `GribReader.from_url` (``index``, ``where``, ``max_workers``, ``timeout``,
        ``storage_options``). For a Zarr source, passed to `ZarrReader` (``variables``, ``group``,
        ``storage_options``, ``coords``, ``cache_bytes``, ``max_workers``). Other sources take no keyword arguments.

    Returns
    -------
    GribReader or ZarrReader
        A `GribReader` for GRIB sources, a `ZarrReader` for Zarr stores. Both iterate `Field` objects and support
        ``where``, ``map``, ``to_table`` and ``to_parquet``.

    Raises
    ------
    ValueError
        If ``format`` is not "grib" or "zarr", if bytes are given with ``format="zarr"``, or the format of a local
        path can't be told apart.
    TypeError
        If keyword arguments are given for a source that takes none.

    Examples
    --------
    >>> reader = gribtoarrow.open("forecast.grib2").where(variable="2t")  # doctest: +SKIP
    >>> table = reader.to_table()  # doctest: +SKIP
    """
    own: dict[str, Any] = {k: v for k, v in (("longitudes", longitudes), ("names", names), ("missing", missing)) if v is not None}
    if format is not None and format not in _FORMATS:
        raise ValueError(f"format must be 'grib' or 'zarr', got {format!r}")

    if isinstance(source, (bytes, bytearray, memoryview)):
        if format == "zarr":
            raise ValueError(
                "format='zarr' needs a store path or URL: a Zarr store is a directory, not bytes"
            )
        _no_kwargs(kwargs, "bytes")
        return GribReader.from_bytes(source, longitudes=longitudes, names=names, missing=missing)

    location = os.fspath(source)
    if isinstance(location, bytes):
        raise TypeError("open() takes str or path-like sources, not bytes paths")

    if location.startswith(_URL_PREFIXES):
        if format == "zarr" or (format is None and _is_zarr_url(location)):
            return ZarrReader(_zarr_store_url(location), **own, **kwargs)
        return GribReader.from_url(_anonymous_https_url(location), **own, **kwargs)

    path = Path(location)
    if format == "zarr" or (format is None and _is_zarr_path(path)):
        return ZarrReader(location, **own, **kwargs)
    if format is None and not _is_grib_file(path):
        raise ValueError(
            f"Cannot tell the format of {location!r}: it is neither a Zarr directory (a name ending in .zarr, or "
            "one with .zmetadata / .zgroup / .zarray / zarr.json) nor a GRIB file (a GRIB suffix or GRIB magic). "
            "Pass format='grib' or format='zarr' to choose."
        )
    _no_kwargs(kwargs, "a local GRIB file")
    return GribReader(location, longitudes=longitudes, names=names, missing=missing)


def summarize(source: Any, **kwargs: Any) -> Summary:
    """
    A header-only `Summary` of GRIB data or a Zarr store: parameters, levels, times, grids and diagnostics.

    Parameters
    ----------
    source
        A path or URL (see `open`), bytes, or a reader (its ``where`` filters apply).
    **kwargs
        Passed to `open` when ``source`` is not a reader.
    """
    reader = source if hasattr(source, "summary") else open(source, **kwargs)
    return reader.summary()
