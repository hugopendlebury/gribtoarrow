"""2-D grid output: `Grid`, the values of one field as a numpy array with its latitudes and longitudes.

``to_numpy_grid()`` of `GribMessage` and `ZarrField` returns one. numpy is imported lazily (``pip install
gribtoarrow[grid]``); importing this module does not need it.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from ._coords import normalise_lonlat

if TYPE_CHECKING:
    import numpy as np
    import numpy.typing as npt

    _Array = npt.NDArray[np.float64]

#: Grids that are a product of two axes: their latitudes / longitudes are 1-D.
AXIS_GRIDS = frozenset({"regular_ll", "regular_gg"})
#: The GRIB grids with a 2-D layout (the others, reduced / unstructured / spectral, are refused).
GRID_TYPES = AXIS_GRIDS | {
    "lambert",
    "polar_stereographic",
    "mercator",
    "lambert_azimuthal_equal_area",
    "rotated_ll",
}


@dataclass(frozen=True, eq=False)
class Grid:
    """One field on its 2-D grid, as numpy arrays.

    Conventions, whatever the scanning mode of the source:

    - Row 0 is the northernmost row and column 0 the westernmost: the image orientation (``imshow(origin="upper")``,
      rasterio and GeoTIFF). For projected grids rows run from the top (largest ``y``) down and columns along ``+x``.
    - Longitudes are in -180..180. A global regular grid whose longitudes are 0..360 is rolled (values the same way) so
      that they ascend from -180. A grid that crosses the antimeridian keeps a continuous, ascending longitude axis
      (for example 170..190) instead of being split.
    - Missing values are NaN.
    - ``lat`` and ``lon`` are 1-D (``(ny,)`` and ``(nx,)``) when the grid is a product of two axes (``regular_ll``,
      ``regular_gg`` and Zarr grids with 1-D latitude / longitude coordinates), else 2-D ``(ny, nx)``.

    A `Grid` also unpacks as ``values, lat, lon = field.to_numpy_grid()``.

    Attributes
    ----------
    values : numpy.ndarray
        float64, shape ``(ny, nx)``.
    lat, lon : numpy.ndarray
        float64, 1-D or 2-D as above.
    grid_type : str
        The GRIB ``gridType`` (``"regular_ll"``, ``"lambert"``, ...); ``"regular_ll"``, ``"curvilinear"`` or
        ``"projected"`` for Zarr.
    crs : str or None
        PROJ string of the grid when known (eccodes ``projString``), None otherwise.
    """

    values: np.ndarray
    lat: np.ndarray
    lon: np.ndarray
    grid_type: str
    crs: str | None = None

    def __iter__(self) -> Iterator[np.ndarray]:
        yield self.values
        yield self.lat
        yield self.lon

    @property
    def shape(self) -> tuple[int, int]:
        """``(ny, nx)``."""
        ny, nx = self.values.shape
        return ny, nx


def unsupported(grid_type: str, detail: str) -> ValueError:
    return ValueError(f"to_numpy_grid needs a grid with a 2-D layout, not gridType {grid_type!r} {detail}")


def numpy() -> Any:
    """The numpy module, imported on first use."""
    try:
        import numpy as np
    except ImportError as error:  # pragma: no cover
        raise ImportError("to_numpy_grid needs numpy: pip install gribtoarrow[grid]") from error
    return np


def _continuous(lon: _Array) -> _Array:
    """``lon`` (a 1-D axis) shifted by multiples of 360 so that consecutive points are less than 180 apart."""
    np = numpy()
    if len(lon) < 2:
        return lon
    wrapped = (np.diff(lon) + 180.0) % 360.0 - 180.0
    along = lon[0] + np.concatenate(([0.0], np.cumsum(wrapped)))
    return lon + 360.0 * np.round((along - lon) / 360.0)


def regular(values: _Array, lat: _Array, lon: _Array) -> tuple[_Array, _Array, _Array]:
    """``values`` of shape ``(len(lat), len(lon))``, the axes in any direction, as north-up, west-to-east arrays with
    longitudes in -180..180."""
    np = numpy()
    if lat[0] < lat[-1]:
        values, lat = values[::-1], lat[::-1]
    lon = _continuous(lon)
    if lon[-1] < lon[0]:
        values, lon = values[:, ::-1], lon[::-1]
    lon = lon - 360.0 * np.floor((lon[0] + 180.0) / 360.0)
    if len(lon) > 1:
        step = float(np.median(np.diff(lon)))
        span = float(lon[-1] - lon[0])
        # a global axis without a repeated end point: the part beyond 180 goes to the front
        if 360.0 - 1e-3 * step <= span + step and span < 360.0 - 1e-3 * step and lon[-1] >= 180.0:
            cut = int(np.argmax(lon >= 180.0))
            lon = np.concatenate((lon[cut:] - 360.0, lon[:cut]))
            values = np.concatenate((values[:, cut:], values[:, :cut]), axis=1)
    return np.ascontiguousarray(values), np.ascontiguousarray(lat), np.ascontiguousarray(lon)


def from_points(
    values: _Array, lat: _Array, lon: _Array, shape: tuple[int, int], grid_type: str
) -> tuple[_Array, _Array, _Array]:
    """A regular lat / lon grid from its points in any order (the order of the scanning mode): every point goes to
    the position of its latitude and longitude."""
    np = numpy()
    nj, ni = shape
    lat_keys, lat_first, lat_index = np.unique(np.round(lat, 9), return_index=True, return_inverse=True)
    lon_keys, lon_first, lon_index = np.unique(np.round(lon, 9), return_index=True, return_inverse=True)
    if len(lat_keys) != nj or len(lon_keys) != ni:
        raise unsupported(grid_type, f"with {len(lat_keys)} distinct latitudes and {len(lon_keys)} longitudes")
    lon_axis = lon[lon_first]
    lon_index = lon_index.reshape(-1)
    if ni > 1:
        # The longitudes are points on a circle: a grid crossing the antimeridian whose longitudes are already wrapped
        # (170..179.75 then -180..-170) sorts into two runs. Start the axis after the largest gap, so it is continuous.
        gaps = np.diff(lon_axis, append=lon_axis[0] + 360.0)
        start = (int(np.argmax(gaps)) + 1) % ni
        if start:
            lon_axis = np.concatenate((lon_axis[start:], lon_axis[:start] + 360.0))
            lon_index = (lon_index - start) % ni
    grid = np.full((nj, ni), np.nan)
    grid[lat_index.reshape(-1), lon_index] = values
    return regular(grid, lat[lat_first], lon_axis)


def oriented(
    values: _Array, lat: _Array, lon: _Array, *, flip_rows: bool | None, flip_columns: bool | None
) -> tuple[_Array, _Array, _Array]:
    """North-up, west-to-east 2-D arrays with longitudes in -180..180. ``flip_rows`` / ``flip_columns`` are True or
    False when the order is known (projected grids) and None to decide from the data: rows are flipped when the mean
    latitude of the first row is below that of the last, columns when the longitude falls along the rows."""
    np = numpy()
    if flip_rows is None:
        flip_rows = bool(np.nanmean(lat[0]) < np.nanmean(lat[-1]))
    if flip_rows:
        values, lat, lon = values[::-1], lat[::-1], lon[::-1]
    if flip_columns is None:
        flip_columns = lon.shape[1] > 1 and bool(
            np.nanmean((lon[:, -1] - lon[:, 0] + 180.0) % 360.0 - 180.0) < 0.0
        )
    if flip_columns:
        values, lat, lon = values[:, ::-1], lat[:, ::-1], lon[:, ::-1]
    # the one rule of normalise_lonlat: [-180, 180), values already inside unchanged, 180 -> -180
    _, wrapped = normalise_lonlat(
        np.ascontiguousarray(lat, dtype=np.float64).reshape(-1),
        np.ascontiguousarray(lon, dtype=np.float64).reshape(-1),
        invalid_lat="null",  # the latitudes are only passed through
    )
    lon = wrapped.to_numpy(zero_copy_only=False).reshape(lon.shape)
    return np.ascontiguousarray(values), np.ascontiguousarray(lat), np.ascontiguousarray(lon)
