"""Several GRIB files as the source of one reader: lists and patterns of files, and the files of a `GribReader`."""

from __future__ import annotations

import glob
import os
import threading
from collections import OrderedDict
from collections.abc import Callable, Iterable, Iterator, Mapping
from typing import Any

from . import _core

#: The files kept open for random access (the inputs of derived fields)
_MAX_OPEN = 16


def is_several(source: Any) -> bool:
    """Whether ``source`` is a collection of sources or a pattern, and not one source."""
    if isinstance(source, (str, os.PathLike)):
        return expand(source) != [source]
    if isinstance(source, (bytes, bytearray, memoryview, Mapping)) or hasattr(source, "read"):
        return False
    return isinstance(source, Iterable)


def expand(source: Any) -> list[Any]:
    """The files of a pattern, sorted; anything else as it is. A file whose name looks like a pattern is that file."""
    if not isinstance(source, (str, os.PathLike)):
        return [source]
    pattern = os.fspath(source)
    if not isinstance(pattern, str) or "://" in pattern or not glob.has_magic(pattern) or os.path.exists(pattern):
        return [source]
    # the index files next to GRIB files (wgrib2, ECMWF, cfgrib) also match "gfs.t00z.pgrb2.0p25.f*"
    found = [p for p in glob.glob(pattern, recursive=True) if os.path.isfile(p) and not p.endswith((".idx", ".index"))]
    if not found:
        raise FileNotFoundError(f"no files match {pattern!r}")
    return sorted(found)


def expand_all(source: Any) -> list[Any]:
    """The sources of a collection, or of a pattern."""
    given = [source] if isinstance(source, (str, os.PathLike)) else source
    items = [item for one in given for item in expand(one)]
    if not items:
        raise ValueError("no files to read")
    return items


def messages(core: _core.GribReader, first_id: int = 0) -> Iterator[tuple[int, _core.GribMessage]]:
    """Every message of ``core`` and its offset, by random access: an iteration of it is not disturbed. The messages are
    numbered from ``first_id``."""
    position, message_id = 0, first_id
    while (message := core.messageAt(position, message_id)) is not None:
        offset, length = message.tryGetKey("offset"), message.tryGetKey("totalLength")
        start = int(offset) if isinstance(offset, (int, float)) else position
        position = start + (int(length) if isinstance(length, (int, float)) and length > 0 else 1)
        message_id += 1
        yield start, message


class Files:
    """The files (or GRIB in memory) of a reader of several. Their messages are numbered through, as if the files were
    one."""

    def __init__(self, items: Iterable[Any], configure: Callable[[_core.GribReader], None]) -> None:
        self.items: list[str | bytes | bytearray | memoryview] = []
        for item in items:
            if isinstance(item, (bytes, bytearray, memoryview)):
                self.items.append(item)
                continue
            if not isinstance(item, (str, os.PathLike)):
                raise TypeError(f"expected GRIB files or GRIB bytes, not {type(item).__name__}")
            path = os.fspath(item)
            if "://" in path:
                raise ValueError(f"{path!r}: read URLs with GribReader.from_url([...]) or gribtoarrow.open([...])")
            if not os.path.exists(path):
                _core.GribReader(path)  # raises NoSuchGribFileException
            self.items.append(path)
        self._configure = configure
        self._open: OrderedDict[int, _core.GribReader] = OrderedDict()
        self._lock = threading.Lock()

    def paths(self) -> list[str]:
        return [item for item in self.items if isinstance(item, str)]

    def name(self, number: int) -> str:
        item = self.items[number]
        return item if isinstance(item, str) else "<memory>"

    def _core_of(self, number: int) -> _core.GribReader:
        item = self.items[number]
        core = _core.GribReader(item if isinstance(item, str) else memoryview(item))
        self._configure(core)
        return core

    def walk(self) -> Iterator[tuple[tuple[int, int], _core.GribMessage]]:
        """Every message and its place, (number of the file, offset). One file is open at a time, also if the messages
        are kept."""
        message_id = 0
        for number in range(len(self.items)):
            core = self._core_of(number)
            try:
                before = message_id
                for offset, message in messages(core, message_id):
                    message_id += 1
                    yield (number, offset), message
                if message_id == before:
                    raise _core.GribException(f"no GRIB message in {self.name(number)}")
            finally:
                core.closeFile()

    def message_at(self, place: tuple[int, int], message_id: int) -> _core.GribMessage | None:
        number, offset = place
        with self._lock:
            core = self._open.pop(number, None)
            if core is None:
                core = self._core_of(number)
            self._open[number] = core
            while len(self._open) > _MAX_OPEN:
                self._open.popitem(last=False)  # closed once the messages being decoded are done with it
        return core.messageAt(offset, message_id)

    def reconfigure(self) -> None:
        """The configuration changed: the files are opened again with the new one."""
        with self._lock:
            self._open.clear()
