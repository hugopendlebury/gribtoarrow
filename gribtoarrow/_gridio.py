"""`to_xarray()` and `to_geotiff()` of `GribMessage` and `ZarrField`: built from a `Grid` and the metadata of the field.

xarray and rasterio are imported lazily (``pip install gribtoarrow[xarray]`` / ``gribtoarrow[geotiff]``).
"""

from __future__ import annotations

import datetime
import importlib
import math
import os
from dataclasses import dataclass, field
from typing import Any

from . import grid as _grid
from .grid import Grid


@dataclass
class FieldMeta:
    """What `to_xarray` / `to_geotiff` need to know about a field besides its `Grid`."""

    name: str
    units: str | None = None
    long_name: str | None = None
    standard_name: str | None = None
    #: extra attributes, written as ``GRIB_<key>`` by to_xarray and as tags by to_geotiff
    grib: dict[str, Any] = field(default_factory=dict)
    level_type: str | None = None
    level: float | None = None
    reference_time: datetime.datetime | None = None
    valid_time: datetime.datetime | None = None


def _unknown(value: Any) -> bool:
    return value is None or (isinstance(value, str) and value.strip().lower() in ("", "unknown", "undefined"))


def _import(module: str, extra: str, what: str) -> Any:
    try:
        return __import__(module)
    except ImportError as error:
        raise ImportError(f"{what} needs {module}: pip install gribtoarrow[{extra}]") from error


def to_xarray(grid: Grid, meta: FieldMeta) -> Any:
    """A CF-style `xarray.DataArray` of ``grid`` with the scalar coordinates and attributes of ``meta``."""
    xr = _import("xarray", "xarray", "to_xarray")
    np = _grid.numpy()
    lat_attrs = {"units": "degrees_north", "standard_name": "latitude", "long_name": "latitude"}
    lon_attrs = {"units": "degrees_east", "standard_name": "longitude", "long_name": "longitude"}
    coords: dict[str, Any]
    if grid.lat.ndim == 1:
        dims = ("latitude", "longitude")
        coords = {
            "latitude": (("latitude",), grid.lat, lat_attrs),
            "longitude": (("longitude",), grid.lon, lon_attrs),
        }
    else:
        dims = ("y", "x")
        coords = {
            "latitude": (dims, grid.lat, lat_attrs),
            "longitude": (dims, grid.lon, lon_attrs),
        }
    if meta.reference_time is not None:
        coords["time"] = np.datetime64(meta.reference_time, "ns")
    if meta.reference_time is not None and meta.valid_time is not None:
        coords["step"] = np.timedelta64(meta.valid_time - meta.reference_time, "ns")
    if meta.valid_time is not None:
        coords["valid_time"] = np.datetime64(meta.valid_time, "ns")
    if meta.level_type and meta.level is not None and meta.level_type not in coords:
        coords[meta.level_type] = float(meta.level)
    attrs: dict[str, Any] = {}
    for key, value in (
        ("units", meta.units),
        ("long_name", meta.long_name),
        ("standard_name", meta.standard_name),
    ):
        if not _unknown(value):
            attrs[key] = value
    for key, value in meta.grib.items():
        if value is not None:
            attrs[f"GRIB_{key}"] = value
    attrs["GRIB_gridType"] = grid.grid_type
    if grid.crs:
        attrs["crs_wkt"] = _wkt(grid.crs)
    return xr.DataArray(grid.values, dims=dims, coords=coords, name=meta.name, attrs=attrs)


def _wkt(crs: str) -> str:
    """The WKT of a PROJ string (the string itself when pyproj / rasterio cannot convert it)."""
    try:
        return importlib.import_module("rasterio.crs").CRS.from_string(crs).to_wkt()
    except Exception:
        pass
    try:
        return importlib.import_module("pyproj").CRS.from_user_input(crs).to_wkt()
    except Exception:
        return crs


def _spacing(axis: Any, name: str) -> float:
    np = _grid.numpy()
    if len(axis) < 2:
        raise ValueError(f"to_geotiff needs at least 2 {name} values to know the cell size")
    steps = np.diff(axis)
    step = float(steps[0])
    if step == 0.0 or not np.all(np.abs(steps - step) <= 1e-6 * abs(step)):
        raise ValueError(f"to_geotiff needs evenly spaced {name} values")
    return step


def to_geotiff(
    grid: Grid, meta: FieldMeta, path: str | os.PathLike[str], *, cog: bool, compress: str, nodata: float
) -> None:
    """Write ``grid`` (regular_ll only) as a float32 single band GeoTIFF, or a Cloud Optimized GeoTIFF."""
    rasterio = _import("rasterio", "geotiff", "to_geotiff")
    np = _grid.numpy()
    if grid.grid_type != "regular_ll" or grid.lat.ndim != 1:
        raise NotImplementedError("to_geotiff supports regular_ll grids; reproject first or use to_xarray()")
    # submodules through importlib: rasterio is an optional extra, and ty must check the package without it
    from_origin = importlib.import_module("rasterio.transform").from_origin

    dx = _spacing(grid.lon, "longitude")
    dy = -_spacing(grid.lat, "latitude")  # north-up: latitudes descend
    if dy <= 0 or dx <= 0:
        raise ValueError("to_geotiff needs a north-up, west-to-east grid")
    transform = from_origin(float(grid.lon[0]) - dx / 2, float(grid.lat[0]) + dy / 2, dx, dy)
    data = grid.values.astype(np.float32)
    if not math.isnan(nodata):
        data = np.where(np.isnan(data), np.float32(nodata), data)
    ny, nx = data.shape
    profile = {
        "driver": "GTiff",
        "height": ny,
        "width": nx,
        "count": 1,
        "dtype": "float32",
        "crs": "EPSG:4326",
        "transform": transform,
        "nodata": nodata,
        "compress": compress,
    }
    tags = {key: str(value) for key, value in meta.grib.items() if value is not None}
    if meta.units:
        tags["units"] = meta.units
    if meta.level_type:
        tags["typeOfLevel"] = meta.level_type
    if meta.level is not None:
        tags["level"] = str(meta.level)
    if meta.reference_time is not None:
        tags["dataDate"] = meta.reference_time.strftime("%Y%m%d")
        tags["dataTime"] = meta.reference_time.strftime("%H%M")
        if meta.valid_time is not None:
            tags["step"] = str((meta.valid_time - meta.reference_time).total_seconds() / 3600.0)

    def write(dataset: Any) -> None:
        dataset.write(data, 1)
        dataset.set_band_description(1, meta.name)
        dataset.update_tags(1, **tags)

    path = os.fspath(path)
    if not cog:
        with rasterio.open(path, "w", **profile) as dataset:
            write(dataset)
        return
    raster_driver_extensions = importlib.import_module("rasterio.drivers").raster_driver_extensions
    MemoryFile = importlib.import_module("rasterio.io").MemoryFile

    if "COG" in raster_driver_extensions().values():
        copy = importlib.import_module("rasterio.shutil").copy

        with MemoryFile() as memory:
            with memory.open(**profile) as dataset:
                write(dataset)
            with memory.open() as source:
                copy(source, path, driver="COG", compress=compress)
        return
    Resampling = importlib.import_module("rasterio.enums").Resampling

    tiled = {**profile, "tiled": True, "blockxsize": 256, "blockysize": 256}
    with rasterio.open(path, "w", **tiled) as dataset:
        write(dataset)
        factors = [f for f in (2, 4, 8, 16, 32) if max(ny, nx) // f >= 16]
        if factors:
            dataset.build_overviews(factors, Resampling.average)
