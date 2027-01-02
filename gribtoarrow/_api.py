"""The common interface of the readers: a `Field` is one 2-D slice of data with its metadata, a `FieldReader`
iterates, selects and exports fields. `GribReader` / `GribMessage` implement it; other formats can follow.

These are structural types (`typing.Protocol`): nothing needs to inherit from them.
"""

from __future__ import annotations

import datetime
import os
from collections.abc import Callable, Iterator, Sequence
from typing import Any, Literal, Protocol, TypeVar, runtime_checkable

import pyarrow as pa

from ._longitudes import Longitudes
from ._missing import Missing
from ._names import ColumnNames
from ._parquet import ParquetResult
from ._variables import VariableNames
from .grid import Grid

_T = TypeVar("_T")
_F_co = TypeVar("_F_co", bound="Field", covariant=True)
_R = TypeVar("_R", bound="FieldReader[Any]")

#: Anything that can be read as a table of locations / conversions: a path to a csv or an Arrow-like object.
TableLike = Any


@runtime_checkable
class Field(Protocol):
    """One horizontal 2-D slice (the whole grid) at fixed values of every other dimension."""

    @property
    def variable(self) -> str:
        """GRIB ``shortName``."""
        ...

    @property
    def level(self) -> float | None: ...

    @property
    def level_type(self) -> str | None:
        """GRIB ``typeOfLevel``."""
        ...

    @property
    def valid_time(self) -> datetime.datetime:
        """Naive datetime holding UTC."""
        ...

    @property
    def reference_time(self) -> datetime.datetime | None:
        """Naive datetime holding UTC."""
        ...

    @property
    def step(self) -> int | None:
        """The end of the field's time window (the lead time of instantaneous fields)."""
        ...

    @property
    def start_step(self) -> int | None:
        """The start of the time window of a statistical field (in the units of `step`): 0 for an accumulation
        ``0-6``, 6 for ``6-12``; equal to `step` for instantaneous fields."""
        ...

    @property
    def step_type(self) -> str | None:
        """The statistic over the window: ``instant``, ``accum``, ``avg``, ``max``, ``min`` ... (ecCodes
        ``stepType``); None if unknown."""
        ...

    @property
    def member(self) -> int | None: ...

    @property
    def units(self) -> str | None: ...

    @property
    def grid_id(self) -> str:
        """Identifies the grid: fields with the same id have the same coordinates."""
        ...

    def get_data(
        self, *, names: ColumnNames | None = None, longitudes: Longitudes | None = None, missing: Missing | None = None
    ) -> pa.Table:
        """Columns Values, Latitudes, Longitudes (the whole grid); value, latitude, longitude with ``names="v1"``."""
        ...

    def get_data_with_locations(
        self, *, names: ColumnNames | None = None, longitudes: Longitudes | None = None, missing: Missing | None = None
    ) -> pa.Table:
        """The rows at the locations set on the reader."""
        ...

    def to_numpy_grid(self) -> Grid:
        """The values as a numpy `Grid` (north-up, west-to-east, NaN for missing); ValueError without a 2-D layout."""
        ...

    def to_xarray(self) -> Any:
        """The field as a CF-style `xarray.DataArray` (needs xarray); ValueError without a 2-D layout."""
        ...

    def to_geotiff(
        self, path: str | os.PathLike[str], *, cog: bool = False, compress: str = "deflate", nodata: float = ...
    ) -> None:
        """Writes a float32 GeoTIFF / COG of a ``regular_ll`` field (needs rasterio); NotImplementedError otherwise."""
        ...

    def get_data_in_shapes(
        self, *, names: ColumnNames | None = None, longitudes: Longitudes | None = None, missing: Missing | None = None
    ) -> pa.Table:
        """The rows at the grid points inside the shapes set on the reader."""
        ...


@runtime_checkable
class FieldReader(Protocol[_F_co]):
    """A source of `Field`s. ``_F_co`` is the concrete field type, so ``map`` callbacks see the real class."""

    def __iter__(self) -> Iterator[_F_co]: ...

    def with_locations(
        self: _R,
        locations: TableLike,
        *,
        nearest: Literal["cell", "valid"] = "cell",
        max_distance: float | None = None,
        neighbours: int = 1,
        interpolate: Literal["idw", "bilinear"] | None = None,
        local_time: bool = False,
        invalid_lat: Literal["drop", "raise", "clamp"] = "drop",
        height: str | None = None,
        model_height: Any = None,
        lapse_rate: float = 6.5,
    ) -> _R: ...

    def with_shapes(
        self: _R,
        shapes: Any,
        label: str | Sequence[str] | None = None,
        properties: Sequence[str] | bool = False,
        if_empty: Literal["nearest", "skip"] = "nearest",
        cells: Literal["centre", "touched", "fraction"] = "centre",
    ) -> _R: ...

    def with_h3(
        self: _R,
        cells_or_shapes: Any,
        resolution: int | None = None,
        *,
        method: Literal["nearest", "bilinear", "idw"] = "nearest",
        invalid_lat: Literal["drop", "raise", "clamp"] = "drop",
    ) -> _R: ...

    def with_conversions(self: _R, conversions: TableLike) -> _R: ...

    def where(self: _R, **selection: Any) -> _R:
        """Keep the fields matching ``variable=``, ``level=``, ``level_type=``, ``step=``, ``start_step=``,
        ``step_type=``, ``member=``, ``valid_time=`` (scalar or ``slice(start, stop)``), ``reference_time=`` or any key of the format;
        a list / set of values matches any of them."""
        ...

    def map(
        self,
        func: Callable[[_F_co], _T],
        *,
        max_workers: int | None = None,
        ordered: bool = True,
        prefetch: int | None = None,
    ) -> Iterator[_T]: ...

    def to_table(
        self,
        max_workers: int | None = None,
        *,
        with_locations: bool | None = None,
        geometry: Literal["point", "wkb", "polygon", "polygon_wkb"] | None = None,
        geometry_point: Literal["location", "grid"] = "location",
        h3_resolution: int | Literal["auto"] | None = None,
        h3_method: Literal["point", "conservative"] = "point",
        names: ColumnNames | None = None,
        longitudes: Longitudes | None = None,
        missing: Missing | None = None,
        identity_columns: bool = False,
        variable_names: VariableNames | None = None,
    ) -> pa.Table: ...

    def to_parquet(
        self,
        path: str | os.PathLike[str],
        *,
        max_workers: int | None = None,
        partition_by: Sequence[str] | None = None,
        layout: Literal["long", "normalized"] = "long",
        with_locations: bool | None = None,
        single_file: bool = False,
        existing: Literal["error", "overwrite"] = "error",
        compression: str = "zstd",
        compression_level: int | None = None,
        byte_stream_split: bool = False,
        float32: bool = False,
        row_group_size: int | None = None,
        max_rows_per_file: int | None = None,
        prefetch: int | None = None,
        geometry: Literal["point", "wkb", "polygon", "polygon_wkb"] | None = None,
        geometry_point: Literal["location", "grid"] = "location",
        h3_resolution: int | Literal["auto"] | None = None,
        h3_method: Literal["point", "conservative"] = "point",
        names: ColumnNames | None = None,
        longitudes: Longitudes | None = None,
        missing: Missing | None = None,
        identity_columns: bool = False,
        variable_names: VariableNames | None = None,
    ) -> ParquetResult: ...
