"""`to_xarray()` of `GribMessage` and `ZarrField`: built from a `Grid` and the metadata of the field.

xarray is imported lazily (``pip install gribtoarrow[xarray]``).
"""

from __future__ import annotations

import datetime
import importlib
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
