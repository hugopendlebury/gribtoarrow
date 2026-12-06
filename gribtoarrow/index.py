"""Parsing of GRIB index files, to find the byte ranges of the messages you want without downloading the file.

Two formats are supported (pure Python, standard library and pyarrow only):

* the **wgrib2 / NOAA ``.idx``** format of GFS, HRRR, NAM ... on AWS, e.g.
  ``1:0:d=2026120100:HGT:1000 mb:anl:`` or ``25:4210533:d=2026120100:APCP:surface:6-12 hour acc fcst:``
* the **ECMWF open data ``.index``** format (JSON lines with ``_offset`` and ``_length`` plus the MARS keys).

Use `read_index` to get a `pyarrow.Table` and `filter_index` (or the ``where`` argument of
`GribReader.from_url`) to select rows.
"""

from __future__ import annotations

import json
import os
import re
from collections.abc import Callable, Mapping
from typing import Any

import pyarrow as pa

from ._remote import read_bytes

#: Selects index rows: a callable taking the row as a dict, a ``{column: value or [values]}`` mapping, or a regular
#: expression (searched in the raw index line, like ``wgrib2 -match``).
Where = Callable[[dict[str, Any]], bool] | Mapping[str, Any] | str

__all__ = ["Where", "filter_index", "read_index", "select_rows"]

_WGRIB2_LINE = re.compile(r"^\d+(\.\d+)?:\d+:")


def _decode(content: bytes | bytearray | str) -> str:
    return content.decode("utf-8", errors="replace") if isinstance(content, (bytes, bytearray)) else content


def _lines(text: str) -> list[str]:
    return [line for line in (raw.strip() for raw in text.splitlines()) if line]


def _detect_format(lines: list[str]) -> str:
    if not lines:
        raise ValueError("The index is empty")
    if lines[0].startswith("{"):
        return "ecmwf"
    if _WGRIB2_LINE.match(lines[0]):
        return "wgrib2"
    raise ValueError(f"Unrecognised index format, first line: {lines[0][:100]!r}")


def _looks_like_content(text: str) -> bool:
    first = text.lstrip()[:200]
    return "\n" in text.strip() or first.startswith("{") or bool(_WGRIB2_LINE.match(first))


def _load(source: str | os.PathLike[str] | bytes | bytearray, timeout: float) -> str:
    if isinstance(source, (bytes, bytearray)):
        return _decode(source)
    if isinstance(source, os.PathLike):
        return _decode(read_bytes(source, timeout=timeout))
    if _looks_like_content(source):
        return source
    return _decode(read_bytes(source, timeout=timeout))


def _fill_lengths(offsets: list[int], total_size: int | None) -> list[int | None]:
    """The length of a message is the distance to the next greater offset (messages of one multi-field
    message share an offset); the last one runs to ``total_size`` when that is known, else it is null."""
    distinct = sorted(set(offsets))
    following = {offset: (distinct[i + 1] if i + 1 < len(distinct) else total_size) for i, offset in enumerate(distinct)}
    lengths: list[int | None] = []
    for offset in offsets:
        end = following[offset]
        lengths.append(None if end is None else end - offset)
    return lengths


def _parse_wgrib2(lines: list[str], total_size: int | None) -> pa.Table:
    columns: dict[str, list[Any]] = {
        name: [] for name in ("message", "offset", "date", "variable", "level", "forecast", "extra", "line")
    }
    for line in lines:
        fields = line.split(":")
        if len(fields) < 6 or not _WGRIB2_LINE.match(line):
            raise ValueError(f"Not a wgrib2 index line: {line[:100]!r}")
        date = fields[2]
        columns["message"].append(int(fields[0].split(".")[0]))
        columns["offset"].append(int(fields[1]))
        columns["date"].append(date[2:] if date.startswith("d=") else date)
        columns["variable"].append(fields[3])
        columns["level"].append(fields[4])
        columns["forecast"].append(fields[5])
        columns["extra"].append(":".join(fields[6:]).strip(":"))
        columns["line"].append(line)
    lengths = _fill_lengths(columns["offset"], total_size)
    return pa.table(
        {
            "message": pa.array(columns["message"], pa.int64()),
            "offset": pa.array(columns["offset"], pa.int64()),
            "length": pa.array(lengths, pa.int64()),
            "date": pa.array(columns["date"], pa.string()),
            "variable": pa.array(columns["variable"], pa.string()),
            "level": pa.array(columns["level"], pa.string()),
            "forecast": pa.array(columns["forecast"], pa.string()),
            "extra": pa.array(columns["extra"], pa.string()),
            "line": pa.array(columns["line"], pa.string()),
        }
    )


def _parse_ecmwf(lines: list[str]) -> pa.Table:
    rows = [json.loads(line) for line in lines]
    keys: list[str] = []
    for row in rows:
        for key in row:
            if key not in ("_offset", "_length") and key not in keys:
                keys.append(key)
    columns: dict[str, pa.Array] = {
        "offset": pa.array([int(row["_offset"]) for row in rows], pa.int64()),
        "length": pa.array([int(row["_length"]) if row.get("_length") is not None else None for row in rows], pa.int64()),
    }
    for key in keys:
        columns[key] = pa.array([None if row.get(key) is None else str(row[key]) for row in rows], pa.string())
    columns["line"] = pa.array(lines, pa.string())
    return pa.table(columns)


def read_index(
    source: str | os.PathLike[str] | bytes | bytearray,
    format: str = "auto",  # noqa: A002
    *,
    total_size: int | None = None,
    timeout: float = 30.0,
) -> pa.Table:
    """
    Parse a GRIB index into a table with one row per message.

    Parameters
    ----------
    source : str, os.PathLike or bytes
        The index content (bytes, or a str holding the lines), a path, an http(s) URL, or an fsspec URL
        (needs fsspec) to read it from.
    format : {"auto", "wgrib2", "ecmwf"}, default "auto"
        ``"wgrib2"`` is the NOAA ``.idx`` format, ``"ecmwf"`` the ECMWF open data ``.index`` JSON lines.
        ``"auto"`` detects it from the first line.
    total_size : int, optional
        Size of the GRIB file in bytes. Only used by the wgrib2 format, whose last line has no length: with the size
        the length of the last message is derived, without it the length is null (meaning "to the end of the file").
    timeout : float, default 30
        Seconds, when the index is fetched from a URL.

    Returns
    -------
    pyarrow.Table
        Always the int64 columns ``offset`` and ``length`` and the raw index line as ``line``. wgrib2 adds
        ``message`` (int64), ``date`` (e.g. ``"2026120100"``), ``variable``, ``level``, ``forecast`` and ``extra``
        (any further fields). ECMWF adds every JSON key (``param``, ``levtype``, ``levelist``, ``step``, ``number`` ...)
        as a string column.
    """
    text = _load(source, timeout)
    lines = _lines(text)
    if format == "auto":
        format = _detect_format(lines)
    if format == "wgrib2":
        return _parse_wgrib2(lines, total_size)
    if format == "ecmwf":
        return _parse_ecmwf(lines)
    raise ValueError(f"Unknown index format {format!r}, expected 'auto', 'wgrib2' or 'ecmwf'")


def _matches_value(cell: Any, wanted: Any) -> bool:
    values = [wanted] if isinstance(wanted, (str, int, float)) else list(wanted)
    return cell in values or str(cell) in {str(v) for v in values}


def select_rows(index: pa.Table, where: Where | None) -> list[int]:
    """The row numbers of ``index`` which match ``where`` (all rows if it is None). See `filter_index`."""
    if where is None:
        return list(range(index.num_rows))
    if isinstance(where, str):
        if "line" not in index.column_names:
            raise ValueError("A regular expression needs the 'line' column of the index")
        pattern = re.compile(where)
        return [i for i, line in enumerate(index.column("line").to_pylist()) if pattern.search(line or "")]
    if callable(where):
        return [i for i, row in enumerate(index.to_pylist()) if where(row)]
    unknown = [name for name in where if name not in index.column_names]
    if unknown:
        raise ValueError(f"Unknown index column(s) {unknown}, the index has {index.column_names}")
    columns = {name: index.column(name).to_pylist() for name in where}
    return [i for i in range(index.num_rows) if all(_matches_value(columns[name][i], where[name]) for name in where)]


def filter_index(index: pa.Table, where: Where | None) -> pa.Table:
    """
    The rows of an index table which match ``where``.

    Parameters
    ----------
    index : pyarrow.Table
        From `read_index`.
    where : callable, mapping, str or None
        * a callable taking the row as a dict and returning a bool,
        * a mapping of column to a value or a list of values (``{"variable": ["TMP", "UGRD"],
          "level": "2 m above ground"}``): a row matches when every column matches, values are compared as text
          so ``{"step": 6}`` matches the string column ``"6"``,
        * a regular expression searched in the raw ``line`` (the ``wgrib2 -match`` idiom, e.g.
          ``r":(TMP|UGRD):2 m above ground:"``),
        * None for every row.
    """
    return index.take(pa.array(select_rows(index, where), pa.int64()))
