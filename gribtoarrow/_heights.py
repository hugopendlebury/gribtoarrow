"""The height of the ground at locations, from the Copernicus DEM GLO-90: a map of the world in files of 1 by 1 degree."""

from __future__ import annotations

import math
import os
import sys
import tempfile
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pyarrow as pa

from . import _gridio
from ._remote import RangeRequestError, read_bytes

__all__ = ["add_heights"]

_BUCKET = "https://copernicus-dem-90m.s3.amazonaws.com"
#: the names of all the files of the map: where there is none, there is no land
_LIST = "tileList.txt"

#: what the licence of the map asks of who passes on data made with it
NOTICE = (
    "produced using Copernicus WorldDEM™-90 © DLR e.V. 2010-2014 and © Airbus Defence and Space GmbH 2014-2018 provided "
    "under COPERNICUS by the European Union and ESA; all rights reserved. The organisations in charge of the Copernicus "
    "programme by law or by delegation do not incur any liability for any use of the Copernicus WorldDEM™-90."
)


def _default_map_dir() -> Path:
    if sys.platform == "win32":
        base = os.environ.get("LOCALAPPDATA") or Path.home() / "AppData" / "Local"
    elif sys.platform == "darwin":
        base = Path.home() / "Library" / "Caches"
    else:
        base = os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache"
    return Path(base) / "gribtoarrow" / "copernicus-dem-90m"


def _map_file(lat: float, lon: float) -> str:
    """The name of the file with a point, without its extension."""
    south = min(math.floor(lat), 89)
    west = math.floor((lon + 180.0) % 360.0 - 180.0)
    return (
        f"Copernicus_DSM_COG_30_{'N' if south >= 0 else 'S'}{abs(south):02}_00_"
        f"{'E' if west >= 0 else 'W'}{abs(west):03}_00_DEM"
    )


def _save(path: Path, data: bytes) -> None:
    """Writes a file whole or not at all: an interrupted download must not look like a map."""
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, temporary = tempfile.mkstemp(dir=path.parent, prefix=path.name, suffix=".part")
    try:
        with os.fdopen(handle, "wb") as f:
            f.write(data)
        os.replace(temporary, path)
    except BaseException:
        os.unlink(temporary)
        raise


def _download(name: str, directory: Path) -> bytes:
    try:
        return read_bytes(f"{_BUCKET}/{name}", timeout=120.0)
    except OSError as error:  # a RangeRequestError also for a file which is not found: it is not a local one
        raise RangeRequestError(
            f"the height map could not be downloaded: {error}. The files which were are in {directory}: run it again to "
            "go on from there"
        ) from error


def _land(directory: Path, offline: bool) -> set[str] | None:
    """The names of the files which exist, None if that is not known (offline, without the list)."""
    path = directory / _LIST
    if not path.is_file():
        if offline:
            return None
        data = _download(_LIST, directory)
        if b"Copernicus_DSM_COG_30_" not in data:
            raise RangeRequestError(f"{_BUCKET}/{_LIST}: not the list of the files of the map")
        _save(path, data)
    return set(path.read_text().split())


def _heights_in(rasterio: Any, path: Path, points: list[tuple[float, float]]) -> list[float]:
    """The height of the pixel with each point (lat, lon) of a file."""
    window = rasterio.windows.Window
    found = []
    with rasterio.open(path) as dataset:
        for lat, lon in points:
            transform = dataset.transform  # north up: no rotation
            column, row = (lon - transform.c) / transform.a, (lat - transform.f) / transform.e
            # The pixels are half a pixel off the degrees, so a point on the edge may be just outside: the pixel next to
            # it. (`dataset.sample` would give 0 there, without an error.)
            column, row = (
                min(max(math.floor(index), 0), size - 1) for index, size in ((column, dataset.width), (row, dataset.height))
            )
            height = float(dataset.read(1, window=window(column, row, 1, 1))[0, 0])
            if not math.isfinite(height) or height == dataset.nodata:
                raise ValueError(f"{path} has no height at latitude {lat}, longitude {lon}")
            found.append(height)
    return found


def heights_at(
    lats: list[float],
    lons: list[float],
    *,
    map_dir: str | os.PathLike[str] | None = None,
    offline: bool = False,
    max_workers: int = 4,
    report: Callable[[str], None] | None = None,
) -> list[float]:
    """The height in metres at each point; 0 at sea."""
    _gridio._import("rasterio", "geotiff", "the height map")
    import importlib

    rasterio = importlib.import_module("rasterio")
    importlib.import_module("rasterio.windows")
    if not lats:
        return []
    directory = _default_map_dir() if map_dir is None else Path(map_dir)
    rows: dict[str, list[int]] = {}
    for i, (lat, lon) in enumerate(zip(lats, lons)):
        rows.setdefault(_map_file(lat, lon), []).append(i)
    absent = [name for name in rows if not (directory / f"{name}.tif").is_file()]
    sea: set[str] = set()
    if absent:
        land = _land(directory, offline)
        if land is not None:
            sea = {name for name in absent if f"{name}.tif" not in land and name not in land}
        absent = [name for name in absent if name not in sea]
    if absent and offline:
        shown = ", ".join(f"{name}.tif" for name in absent[:5]) + (", ..." if len(absent) > 5 else "")
        hint = "" if (directory / _LIST).is_file() else f" (without {_LIST} there, files of the sea are also missed)"
        raise FileNotFoundError(f"{len(absent)} file(s) of the height map are not in {directory}{hint}: {shown}")

    def download(name: str) -> None:
        data = _download(f"{name}/{name}.tif", directory)
        if data[:4] not in (b"II*\0", b"MM\0*", b"II+\0", b"MM\0+"):
            raise RangeRequestError(f"{_BUCKET}/{name}/{name}.tif: not a TIFF file")
        _save(directory / f"{name}.tif", data)

    if absent:
        if report is not None:
            report(f"downloading {len(absent)} file(s) of the height map, a few MB each, to {directory}")
        with ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(absent)))) as pool:
            futures = [pool.submit(download, name) for name in absent]
            try:
                for future in futures:
                    future.result()
            except BaseException:
                pool.shutdown(wait=False, cancel_futures=True)
                raise
    heights = [0.0] * len(lats)
    for name, indices in rows.items():
        if name in sea:
            continue
        points = [(lats[i], (lons[i] + 180.0) % 360.0 - 180.0) for i in indices]
        for i, height in zip(indices, _heights_in(rasterio, directory / f"{name}.tif", points)):
            heights[i] = round(height, 1)
    at_sea = sum(len(rows[name]) for name in sea)
    if at_sea and report is not None:
        report(f"{at_sea} location(s) where the map has no land got the height 0")
    return heights


def fill_heights(table: pa.Table, column: str, **options: Any) -> tuple[pa.Table, list[int]]:
    """``table`` with the heights missing in ``column``, and the rows which were filled."""
    from ._reader import _require_columns

    _require_columns(table, {"lat": pa.float64(), "lon": pa.float64()}, " the locations")
    if column in ("lat", "lon"):
        raise ValueError(f"column={column!r} holds the coordinates")
    known: list[float | None] = [None] * table.num_rows
    if column in table.column_names:
        try:
            known = table[column].cast(pa.float64()).to_pylist()
        except pa.ArrowInvalid as error:
            raise ValueError(f"the column {column!r} does not hold numbers: {error}") from None
    missing = [i for i, height in enumerate(known) if height is None or math.isnan(height)]
    lats, lons = (table[name].cast(pa.float64()).to_pylist() for name in ("lat", "lon"))
    for i in missing:
        if lats[i] is None or lons[i] is None or not (abs(lats[i]) <= 90 and math.isfinite(lons[i])):
            raise ValueError(f"row {i + 1} has no valid location: lat {lats[i]}, lon {lons[i]}")
    found = heights_at([lats[i] for i in missing], [lons[i] for i in missing], **options)
    for i, height in zip(missing, found):
        known[i] = height
    values = pa.array(known, pa.float64())
    if column in table.column_names:
        return table.set_column(table.column_names.index(column), column, values), missing
    return table.append_column(column, values), missing


def add_heights(
    locations: Any,
    *,
    column: str = "elevation",
    map_dir: str | os.PathLike[str] | None = None,
    offline: bool = False,
    max_workers: int = 4,
) -> pa.Table:
    """
    Adds the height of the ground to a table of locations, from a free map of the world.

    The map is the Copernicus DEM GLO-90, with a height every 90 m. The files of it which are needed, one for each degree
    of latitude and longitude, a few MB each, are downloaded once and kept. On the command line:
    ``gribtoarrow heights stations.csv -o stations_with_heights.csv``.

    Parameters
    ----------
    locations : Arrow table, DataFrame or path of a CSV file
        As for ``with_locations``: the columns ``lat`` and ``lon``, and any others, which are kept.
    column : str, default "elevation"
        The column of the heights. If there is one already, its values are kept and only the missing ones are looked up.
    map_dir : path, optional
        Where the files of the map are kept: by default ``gribtoarrow/copernicus-dem-90m`` in the user's cache
        directory. May hold files you downloaded, under the names they have at
        https://registry.opendata.aws/copernicus-dem/.
    offline : bool, default False
        Download nothing: raise ``FileNotFoundError`` if a file is not in ``map_dir``.
    max_workers : int, default 4
        Downloads at the same time.

    Returns
    -------
    pyarrow.Table
        The locations with the heights, in metres above sea level (EGM2008). Where the map has no land the height is 0.

    Raises
    ------
    ImportError
        Without rasterio: ``pip install gribtoarrow[geotiff]``.
    OSError
        If a file of the map can not be downloaded. No height is made up, and the files which were downloaded are kept.

    Notes
    -----
    The map is of the surface, so it has the height of roofs and treetops. If you pass on data made with it, its licence
    asks for this notice: "produced using Copernicus WorldDEM™-90 © DLR e.V. 2010-2014 and © Airbus Defence and Space GmbH
    2014-2018 provided under COPERNICUS by the European Union and ESA; all rights reserved", and for the sentence that
    the organisations in charge of the Copernicus programme do not incur any liability for any use of it.

    Examples
    --------
    >>> stations = gribtoarrow.add_heights("stations.csv")
    >>> reader.with_locations(stations).to_table()     # with the column elevation
    """
    from ._reader import _read_csv, _to_table

    table = _read_csv(locations) if isinstance(locations, (str, os.PathLike)) else _to_table(locations)
    return fill_heights(table, column, map_dir=map_dir, offline=offline, max_workers=max_workers)[0]
