"""`gribtoarrow.open`: one entry point for GRIB files, GRIB bytes and Zarr stores.

The dispatch rules are in ``docs/plans/zarr.md`` section 4.
"""

from __future__ import annotations

import os
from collections.abc import Iterable
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlsplit

from ._longitudes import Longitudes
from ._missing import Missing
from ._names import ColumnNames
from ._reader import GribReader
from ._sources import expand_all, is_several
from ._stores import _anonymous_https_url
from ._summary import Summary
from ._table import TableReader, open_table
from ._variables import VariableNames
from ._zarr import ZarrReader

_FORMATS = ("grib", "zarr", "table")
_TABLE_SUFFIXES = (".parquet", ".pq")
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


def _is_table_path(path: Path) -> bool:
    """A Parquet file (by suffix), or a directory with Parquet files (a long export, or a normalized one)."""
    if path.is_file():
        return path.suffix.lower() in _TABLE_SUFFIXES
    if not path.is_dir():
        return False
    return any(name.endswith(_TABLE_SUFFIXES) for _, _, names in os.walk(path) for name in names)


def _no_kwargs(kwargs: dict[str, Any], what: str) -> None:
    if kwargs:
        names = ", ".join(sorted(kwargs))
        raise TypeError(f"open() of {what} takes no keyword arguments, got: {names}")


def open(  # noqa: A001 - the public name, shadowing the builtin in this module only
    source: str | os.PathLike[str] | bytes | bytearray | memoryview | Iterable[Any],
    *,
    format: str | None = None,  # noqa: A002 - part of the public signature
    longitudes: Longitudes | None = None,
    names: ColumnNames | None = None,
    missing: Missing | None = None,
    variable_names: VariableNames | None = None,
    **kwargs: Any,
) -> GribReader | ZarrReader | TableReader:
    """
    Open GRIB data, a Zarr store or Parquet files behind the common `FieldReader` interface.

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
        * a local Parquet file (``.parquet`` / ``.pq``) or a directory of Parquet files (a long export or a
          ``layout="normalized"`` one) is a table, opened with `open_table`.
        * several GRIB files: a list of paths or a pattern (``"gfs.t00z.pgrb2.0p25.f*"``), see `GribReader`, or a list
          of URLs, see `GribReader.from_url`. They are one reader, whose ``message_id`` runs on from file to file.
    format : {"grib", "zarr", "table"}, optional
        Forces the format and skips the detection above. ``format="zarr"`` also opens a directory whose name does
        not end in ``.zarr`` and a URL without a Zarr-looking path. ``format="table"`` opens a local path (a Parquet file or directory) as a table whatever its name. Bytes cannot
        be Zarr or a table.
    longitudes : {"normalised", "file", "both"}, optional
        The longitudes of the output of the reader and everything made from it (see `gribtoarrow.get_defaults` for
        where the default comes from).
    names : {"legacy", "v1"}, optional
        The column names of the output of the reader, as ``longitudes``.
    missing : {"null", "file"} or float, optional
        What a point missing under a GRIB bitmap holds in the tables of the reader, as ``longitudes``: null (the
        default), the field's own marker (``"file"``) or a number.
    variable_names : {"off", "eccodes", "noaa", "canonical"} or mapping, optional
        Add the ``variable`` and ``units`` columns to the tables of this reader (see `GribReader.to_table`), as ``longitudes``.
    **kwargs
        For a GRIB URL, passed to `GribReader.from_url` (``index``, ``where``, ``max_workers``, ``timeout``,
        ``storage_options``). For a Zarr source, passed to `ZarrReader` (``variables``, ``group``,
        ``storage_options``, ``coords``, ``cache_bytes``, ``max_workers``). For a table, passed to `TableReader`
        (``field_by``, ``radius``, ``keep``, ``variables``). Other sources take no keyword arguments.

    Returns
    -------
    GribReader, ZarrReader or TableReader
        A `GribReader` for GRIB sources, a `ZarrReader` for Zarr stores, a `TableReader` for Parquet. All iterate `Field` objects and support
        ``where``, ``map``, ``to_table`` and ``to_parquet``.

    Raises
    ------
    ValueError
        If ``format`` is not "grib", "zarr" or "table", if bytes or a URL are given with ``format="table"`` (or bytes
        with ``format="zarr"``), or the format of a local path can't be told apart.
    TypeError
        If keyword arguments are given for a source that takes none.

    Examples
    --------
    >>> reader = gribtoarrow.open("forecast.grib2").where(variable="2t")  # doctest: +SKIP
    >>> table = reader.to_table()  # doctest: +SKIP
    """
    own: dict[str, Any] = {k: v for k, v in (("longitudes", longitudes), ("names", names), ("missing", missing), ("variable_names", variable_names)) if v is not None}
    if format is not None and format not in _FORMATS:
        raise ValueError(f"format must be 'grib', 'zarr' or 'table', got {format!r}")

    if is_several(source):
        return _open_several(expand_all(source), format, own, kwargs)

    if isinstance(source, (bytes, bytearray, memoryview)):
        if format == "zarr":
            raise ValueError(
                "format='zarr' needs a store path or URL: a Zarr store is a directory, not bytes"
            )
        if format == "table":
            raise ValueError("format='table' needs a Parquet path: a table is read from files, not from GRIB bytes")
        _no_kwargs(kwargs, "bytes")
        return GribReader.from_bytes(source, **own)

    location = os.fspath(cast("str | os.PathLike[str]", source))
    if isinstance(location, bytes):
        raise TypeError("open() takes str or path-like sources, not bytes paths")

    if location.startswith(_URL_PREFIXES):
        if format == "table":
            raise ValueError("format='table' needs a local Parquet path, not a URL")
        if format == "zarr" or (format is None and _is_zarr_url(location)):
            return ZarrReader(_zarr_store_url(location), **own, **kwargs)
        return GribReader.from_url(_anonymous_https_url(location), **own, **kwargs)

    path = Path(location)
    if format == "table" or (format is None and not _is_zarr_path(path) and _is_table_path(path)):
        return open_table(location, **own, **kwargs)
    if format == "zarr" or (format is None and _is_zarr_path(path)):
        return ZarrReader(location, **own, **kwargs)
    if format is None and not _is_grib_file(path):
        raise ValueError(
            f"Cannot tell the format of {location!r}: it is neither a Zarr directory (a name ending in .zarr, or "
            "one with .zmetadata / .zgroup / .zarray / zarr.json), a GRIB file (a GRIB suffix or GRIB magic) nor "
            "Parquet (a .parquet file, or a directory of them). "
            "Pass format='grib', 'zarr' or 'table' to choose."
        )
    _no_kwargs(kwargs, "a local GRIB file")
    return GribReader(location, **own)


def _open_several(items: list[Any], format: str | None, own: dict[str, Any], kwargs: dict[str, Any]) -> GribReader:  # noqa: A002
    if format not in (None, "grib"):
        raise ValueError(f"format={format!r}: several files can only be GRIB")
    texts = [os.fspath(item) for item in items if isinstance(item, (str, os.PathLike))]
    urls = [text for text in texts if text.startswith(_URL_PREFIXES)]
    if urls:
        if len(urls) < len(items):
            raise ValueError("URLs and local files can not be opened together: make a reader of each, or use scan_grib")
        if format is None and any(map(_is_zarr_url, urls)):
            raise ValueError("several files can only be GRIB: open each Zarr store by itself")
        return GribReader.from_url([_anonymous_https_url(url) for url in urls], **own, **kwargs)
    _no_kwargs(kwargs, "local GRIB files")
    for text in texts:
        if format is None and os.path.exists(text) and not _is_grib_file(Path(text)):
            raise ValueError(f"{text!r} is not a GRIB file, and several files can only be GRIB (format='grib' skips this check)")
    return GribReader(items, **own)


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
