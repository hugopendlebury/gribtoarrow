"""Python layer of gribtoarrow.

Everything that needs eccodes lives in the compiled ``gribtoarrow._core`` module, which exchanges
Arrow data through the Arrow PyCapsule protocol. This module uses only pyarrow's *Python* API
(csv reading, casting, ``pyarrow.compute``) so the wheel is independent of the installed pyarrow version.
"""

from __future__ import annotations

import contextlib
import contextvars
import datetime
import functools
import math
import os
import threading
import warnings
from collections import deque
from collections.abc import Callable, Iterable, Iterator, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from typing import (
    TYPE_CHECKING,
    Any,
    Generic,
    Literal,
    NamedTuple,
    TypeVar,
    Union,
    cast,
)

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv

from . import (
    _coords,
    _core,
    _gridio,
    _height_correction,
    _longitudes,
    _missing,
    _names,
    _settings,
    _sources,
    _variables,
)
from . import geometry as _geometry
from . import grid as _grid
from . import h3 as _h3
from . import shapes as _shapes
from ._core import (
    ArrowGenericException,
    InvalidCSVException,
    InvalidSchemaException,
    NoSuchLocationsFileException,
)
from ._located import (
    FRACTION_TYPE,
    LOCATION_TAIL,
    RANK_TYPE,
    SHAPE_TAIL,
    LocationOptions,
    located_columns,
    location_options,
    location_zones,
    repeat,
    repeat_string,
    with_local_time,
)
from ._longitudes import Longitudes
from ._missing import Missing
from ._names import ColumnNames
from ._remote import ByteRange, RangeSource, fetch_ranges
from ._summary import Summary, TooManyMessages, summarize_reader
from ._variables import VariableNames
from .index import Where, read_index, select_rows

if TYPE_CHECKING:
    from ._parquet import ParquetResult

#: Anything that can be read as a table of locations / conversions: a path to a csv, or an Arrow-like object
#: (pyarrow Table / RecordBatch, polars DataFrame, anything exposing ``__arrow_c_stream__``).
TableLike = Union[str, "os.PathLike[str]", pa.Table, Any]

_EPOCH = datetime.datetime(1970, 1, 1)

_LOCATION_FIELDS: dict[str, pa.DataType] = {"lat": pa.float64(), "lon": pa.float64()}

_CONVERSION_FIELDS: dict[str, pa.DataType] = {
    "parameterId": pa.int64(),
    "addition_value": pa.float64(),
    "subtraction_value": pa.float64(),
    "multiplication_value": pa.float64(),
    "division_value": pa.float64(),
    "ceiling_value": pa.float64(),
}


def _compute(name: str) -> Callable[..., Any]:
    """A pyarrow.compute function by name (pc.add etc. are generated at import time, invisible to type checkers)."""

    def operation(values: Any, operand: Any) -> Any:
        return pc.call_function(name, [values, operand])

    operation.__name__ = name
    return operation


# In priority order: the first operation with a value wins. ceiling_value is not applied yet.
_OPERATIONS: tuple[tuple[str, Callable[..., Any]], ...] = (
    ("addition_value", _compute("add")),
    ("subtraction_value", _compute("subtract")),
    ("multiplication_value", _compute("multiply")),
    ("division_value", _compute("divide")),
)

_UINT32_MAX = 2**32 - 1

_T = TypeVar("_T")
#: The kind of field a reader yields (`GribMessage` for `GribReader`)
_F = TypeVar("_F")
#: The type of the reader itself, so that the chainable methods return the subclass
_R = TypeVar("_R", bound="_BaseReader[Any]")

#: Upper bound of the default number of worker threads of `GribReader.map` / `GribReader.to_table`
_MAX_DEFAULT_WORKERS = 32


def _view_to_plain(table: pa.Table) -> pa.Table:
    """Cast string_view / binary_view columns (e.g. from polars) to large_string / large_binary.

    Not every pyarrow compute kernel (such as take) supports the view types yet."""
    for i, field in enumerate(table.schema):
        if field.type == pa.string_view():
            table = table.set_column(i, field.name, table.column(i).cast(pa.large_string()))
        elif field.type == pa.binary_view():
            table = table.set_column(i, field.name, table.column(i).cast(pa.large_binary()))
        elif pa.types.is_dictionary(field.type) and field.type.value_type in (pa.string_view(), pa.binary_view()):
            # a polars Categorical: pyarrow can not cast the view values of a dictionary, so decode it chunk by chunk
            plain = pa.large_string() if field.type.value_type == pa.string_view() else pa.large_binary()
            chunks = [c.dictionary.cast(plain).take(c.indices) for c in table.column(i).chunks]
            table = table.set_column(i, field.name, pa.chunked_array(chunks, type=plain))
    return table


def _to_table(obj: Any) -> pa.Table:
    """Normalise anything Arrow-like (pyarrow, polars, duckdb ... via ``__arrow_c_stream__``) to a pyarrow Table."""
    if isinstance(obj, pa.Table):
        return obj
    if isinstance(obj, pa.RecordBatch):
        return pa.Table.from_batches([obj])
    if hasattr(obj, "__arrow_c_stream__"):
        return _view_to_plain(pa.RecordBatchReader.from_stream(obj).read_all())
    if hasattr(obj, "to_arrow"):  # older polars
        return obj.to_arrow()
    return pa.table(obj)


def _read_csv(path: Any, column_types: dict[str, pa.DataType] | None = None) -> pa.Table:
    path = os.fspath(path)
    convert_options = pacsv.ConvertOptions(column_types=column_types) if column_types else None
    try:
        return pacsv.read_csv(path, convert_options=convert_options)
    except OSError as e:
        raise NoSuchLocationsFileException(f"Unable to find Locations file {path} {e}") from None
    except pa.ArrowException as e:
        raise InvalidCSVException(
            "Invalid CSV file - is there a formatting error with file "
            f"Error reading results into arrow table is this a valid CSV ? {e}"
        ) from None


def _require_columns(table: pa.Table, required: Iterable[str], table_name: str) -> None:
    names = set(table.column_names)
    for col in required:
        if col not in names:
            raise InvalidSchemaException(f"Column {col} is not present in schema of table {table_name}")


def _cast_columns(table: pa.Table, field_types: dict[str, pa.DataType]) -> pa.Table:
    for i, name in enumerate(table.column_names):
        wanted = field_types.get(name)
        if wanted is None or table.schema.field(i).type == wanted:
            continue
        try:
            column = table.column(i).cast(wanted)
        except pa.ArrowException as e:
            raise InvalidSchemaException(f"Unable to cast conversion column {name} {e}") from None
        table = table.set_column(i, pa.field(name, wanted), column)
    return table


def _combine(values: pa.Array | pa.ChunkedArray) -> pa.Array:
    return values.combine_chunks() if isinstance(values, pa.ChunkedArray) else values


def _micros_to_datetime(micros: int) -> datetime.datetime:
    # naive datetime holding the UTC wall clock fields (never depends on the local time zone)
    return _EPOCH + datetime.timedelta(microseconds=micros)


def _default_workers() -> int:
    count = getattr(os, "process_cpu_count", os.cpu_count)() or 1
    return max(1, min(count, _MAX_DEFAULT_WORKERS))


#: the columns ``identity_columns=True`` adds to the rows of a field: the types of the location results
IDENTITY_COLUMNS: dict[str, pa.DataType] = {"forecast_date": pa.timestamp("us"), "modelNo": pa.uint8()}

_ID_FIELDS: dict[str, pa.DataType] = {
    "message_id": pa.int64(),
    "shortName": pa.dictionary(pa.int8(), pa.string()),
    "parameterId": pa.int32(),
    "step": pa.int64(),
    "startStep": pa.int64(),
    "level": pa.int64(),
    "typeOfLevel": pa.dictionary(pa.int8(), pa.string()),
    "datetime": pa.timestamp("us"),
}


def _grib_radius_km(message: GribMessage) -> float | None:
    """The earth radius (km) GRIB uses for the distances of a message (eccodes' ``grib_nearest_get_radius``, as
    ``getNearestRadiusKm`` in gribmessage.cpp): the ``radius`` key (metres), else the mean of the earth's major and
    minor axes; None if the message has neither."""
    radius = message.try_get_key("radius")
    if isinstance(radius, (int, float)) and not isinstance(radius, bool):
        return float(radius) / 1000.0 if 0 < radius < 2**31 - 1 else None
    major, minor = message.try_get_key("earthMajorAxisInMetres"), message.try_get_key("earthMinorAxisInMetres")
    if isinstance(major, (int, float)) and isinstance(minor, (int, float)) and major > 0 and minor > 0:
        return (float(major) + float(minor)) / 2.0 / 1000.0
    return None


#: the grid types whose values `GribMessage.get_data` gives in the canonical (+i, +j) order whatever the scanning mode
_CANONICAL_ORDER = ("lambert", "polar_stereographic", "mercator", "lambert_azimuthal_equal_area")


def _grib_grid_info(message: GribMessage) -> dict[str, Any]:
    """``gridType``, ``Ni``, ``Nj`` and ``radius_km`` of a message, for the metadata of an export (`_gridmeta`)."""
    grid_type = message.try_get_key("gridType")
    sizes: list[Any] = []
    for key, alias in (("Ni", "Nx"), ("Nj", "Ny")):
        value = message.try_get_key(key)
        sizes.append(message.try_get_key(alias) if value is None else value)
    if message.try_get_key("jPointsAreConsecutive") == 1 and grid_type not in _CANONICAL_ORDER:
        sizes = [None, None]  # the points run along j: not the row-major (Nj, Ni) order the metadata promises
    return {
        "gridType": grid_type if isinstance(grid_type, str) else None,
        "Ni": sizes[0],
        "Nj": sizes[1],
        "radius_km": _grib_radius_km(message),
    }


def _message_identity(message: GribMessage) -> dict[str, Any]:
    """The values of the columns of `to_table` which identify a message (`_ID_FIELDS`), from its header."""
    core = message._core
    level = message.try_get_key("level")
    return {
        "message_id": core.getGribMessageId(),
        "shortName": core.getShortName(),
        "parameterId": core.getParameterId(),
        "step": core.getStep(),
        "startStep": core.getStartStep(),
        "level": level if isinstance(level, int) else None,
        "typeOfLevel": message.get_string_parameter_or_default("typeOfLevel", ""),
        "datetime": core.getObsDateMicros(),
    }


def _message_table(message: GribMessage, with_locations: bool, missing: Missing = "null") -> pa.Table:
    """The data of a message with columns identifying it in front (used by `GribReader.to_table`)."""
    if not with_locations:
        data = message.get_data(names="legacy", longitudes="file", missing=missing)
    elif message._reader._shapes is not None:
        data = message.get_data_in_shapes(names="legacy", longitudes="file", missing=missing)
    else:
        data = message.get_data_with_locations(names="legacy", longitudes="file", missing=missing)
    n = data.num_rows
    identity = {
        name: repeat_string(value, n) if pa.types.is_dictionary(_ID_FIELDS[name]) else repeat(value, _ID_FIELDS[name], n)
        for name, value in _message_identity(message).items()
    }
    return _prepend_identity(data, identity)


def _prepend_identity(data: pa.Table, identity: dict[str, pa.Array]) -> pa.Table:
    """``data`` with the identifying columns of `to_table` in front (those it does not already have)."""
    identity = dict(identity)
    for name in data.column_names:  # the location columns already hold parameterId and datetime
        identity.pop(name, None)
    table = data
    for position, (name, column) in enumerate(identity.items()):
        table = table.add_column(position, name, column)
    return table


def _numpy_grid(message: Any, table: pa.Table) -> _grid.Grid:
    """`to_numpy_grid` of ``table`` (legacy names, longitudes as stored), laid out by the grid of ``message``. Nulls
    (points missing under a bitmap) are NaN."""
    np = _grid.numpy()
    grid_type = message.get_string_parameter_or_default("gridType", "")
    layout = _layout(message, table.num_rows)
    if grid_type not in _grid.GRID_TYPES or layout is None:
        raise _grid.unsupported(grid_type, f"with {table.num_rows} points")

    def column(name: str) -> Any:
        return np.asarray(pc.fill_null(table.column(name), math.nan).to_numpy()).astype(np.float64, copy=False)

    values, lat, lon = column("Values"), column("Latitudes"), column("Longitudes")
    if grid_type in _grid.AXIS_GRIDS:
        values, lat, lon = _grid.from_points(values, lat, lon, layout, grid_type)
    else:
        shape = layout
        values, lat, lon = (a.reshape(shape) for a in (values, lat, lon))
        if grid_type == "rotated_ll":
            values, lat, lon = _grid.oriented(values, lat, lon, flip_rows=None, flip_columns=None)
        else:  # the iterator gives +i, +j (y up): the rows are flipped to start at the top
            values, lat, lon = _grid.oriented(values, lat, lon, flip_rows=True, flip_columns=False)
    crs = message.get_string_parameter_or_default("projString", "") or None
    return _grid.Grid(values, lat, lon, grid_type, crs)


def _field_meta(field: Any) -> _gridio.FieldMeta:
    """What `to_xarray` / `to_geotiff` write about a GRIB field (a message or a derived field): its identity, and the
    window of a statistical field (``startStep``, ``stepType``)."""

    def text(key: str) -> str | None:
        value = field.try_get_key(key)
        return value if isinstance(value, str) else None

    grib: dict[str, Any] = {
        "paramId": field.try_get_key("paramId"),
        "shortName": field.variable,
        "dataDate": field.try_get_key("dataDate"),
        "dataTime": field.try_get_key("dataTime"),
    }
    if field.step_type not in (None, "instant"):
        grib["startStep"] = field.start_step
        grib["stepType"] = field.step_type
    return _gridio.FieldMeta(
        name=field.variable,
        units=field.units,
        long_name=text("name"),
        standard_name=text("cfName"),
        grib=grib,
        level_type=field.level_type,
        level=field.level,
        reference_time=field.reference_time,
        valid_time=field.valid_time,
    )


def _layout(message: GribMessage, n: int) -> tuple[int, int] | None:
    """(Nj, Ni) of the 2-D layout of a message's ``n`` points, None for reduced / unstructured grids."""
    grid_type = message.get_string_parameter_or_default("gridType", "")
    for rows, columns in (("Nj", "Ni"), ("Ny", "Nx")):
        nj = message.get_numeric_parameter_or_default(rows, -1)
        ni = message.get_numeric_parameter_or_default(columns, -1)
        if nj >= 1 and ni >= 1:
            break
    if nj < 2 or ni < 2 or nj * ni != n or "reduced" in grid_type:
        return None
    return nj, ni


def _cell_shape(message: GribMessage, n: int) -> tuple[int, int]:
    """(Nj, Ni) of the 2-D layout of a message's ``n`` points, as the cells of ``with_shapes(cells="touched")`` need it."""
    layout = _layout(message, n)
    if layout is None:
        grid_type = message.get_string_parameter_or_default("gridType", "")
        raise ValueError(
            f"geometry='polygon' needs a grid with a 2-D layout (cells='touched' has the same restriction), "
            f"not gridType {grid_type!r} with {n} points"
        )
    return layout


def _cell_table(
    reader: Any, table: pa.Table, encoding: _geometry.Encoding, message: GribMessage
) -> pa.Table:
    """``table`` (the whole grid of ``message``) with the polygons of its cells. The polygons of a grid are built once
    per reader and shared by its messages."""
    if "Latitudes" not in table.column_names:
        raise ValueError(
            "geometry='polygon' / 'polygon_wkb' is the cells of whole grids: it can not be combined with "
            "with_locations or with_shapes (use geometry='point' or 'wkb' for their rows)"
        )
    polygon = encoding  # "polygon" or "polygon_wkb"
    grid = message.grid_id
    cache = reader._cells
    key = (grid, polygon, table.num_rows)
    # Messages are converted by several threads (map). Holding the lock while building makes the polygons of a grid
    # really built once (the others wait for them) and keeps the eviction from dropping a grid that is still in use.
    with reader._cells_lock:
        cells = cache.get(key) if grid else None
        if cells is None:
            cells = _geometry.cell_polygons(
                table.column("Latitudes"),
                table.column("Longitudes"),
                _cell_shape(message, table.num_rows),
                cast(Any, polygon),
            )
            if grid:
                while len(cache) >= 2:  # a few grids at most: the arrays are large
                    cache.pop(next(iter(cache)), None)
                cache[key] = cells
    field = _geometry.geometry_field(
        encoding, large=pa.types.is_large_binary(cells.type)
    )
    result = table.append_column(field, pa.chunked_array([cells], type=field.type))
    metadata = dict(result.schema.metadata or {})
    metadata[b"geo"] = _geometry._geoparquet(encoding, field.name)
    return result.replace_schema_metadata(metadata)


def _comparable(value: Any) -> Any:
    """Timezone aware datetimes become naive UTC, the form the fields hold their times in."""
    if isinstance(value, datetime.datetime) and value.tzinfo is not None:
        return value.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    return value


def _predicate(reader: _BaseReader[Any], name: str, wanted: Any) -> Callable[[Any], bool]:
    """The test of one ``where`` condition: a function of a field."""
    if name in _SELECTORS:

        def value_of(field: Any) -> Any:
            return getattr(field, name)

        raw = False
    else:

        def value_of(field: Any) -> Any:
            return reader._raw_key(field, name)

        raw = True

    def same(value: Any, candidate: Any) -> bool:
        if value == candidate:
            return True
        # a raw key is typed by the file (an int), while the caller may well write "500"
        return raw and value is not None and candidate is not None and str(value) == str(candidate)

    if isinstance(wanted, slice):
        if wanted.step is not None:
            raise ValueError(f"where({name}=slice(...)) does not support a step")
        start, stop = _comparable(wanted.start), _comparable(wanted.stop)

        def in_slice(field: Any) -> bool:
            value = value_of(field)
            if value is None:
                return False
            return (start is None or value >= start) and (stop is None or value < stop)

        return in_slice
    if isinstance(wanted, (list, tuple, set, frozenset, range)):
        candidates = [_comparable(c) for c in wanted]
        return lambda field: any(same(value_of(field), c) for c in candidates)
    candidate = _comparable(wanted)
    return lambda field: same(value_of(field), candidate)


#: The names of `where` which are properties of a field (the others are keys of the format)
_SELECTORS = frozenset(
    {"variable", "level", "level_type", "step", "start_step", "step_type", "member", "valid_time", "reference_time"}
)


def _find_index(location: str, timeout: float) -> pa.Table:
    """The index of a GRIB file: ``location + ".idx"`` (wgrib2 style) or else ``.index`` in place of the extension
    (ECMWF open data)."""
    errors: list[str] = []
    missing = True
    for candidate in (location + ".idx", location.rsplit(".", 1)[0] + ".index"):
        try:
            return read_index(candidate, timeout=timeout)
        except (OSError, ImportError, ValueError) as e:
            errors.append(f"{candidate}: {e}")
            missing = missing and isinstance(e, FileNotFoundError)
    message = "Unable to find an index for " + location + ", tried " + "; ".join(errors)
    # FileNotFoundError only when neither index exists: a failure that may be transient (a reset connection, a 5xx
    # after the retries) must not pass for a file that was never published
    raise FileNotFoundError(message) if missing else OSError(message)


class GribMessage:
    """
    A single message of a GRIB file, as returned by iterating a `GribReader`.

    It gives access to attributes such as the parameter id (`get_parameter_id`) and to the data:

    `get_data()` returns all the data present in the values array of the message, even if locations were
    defined in the reader.
    `get_data_with_locations()` restricts the results to the locations defined in the reader which are
    within the bounds of the coordinates of the message.

    A message also implements the Arrow PyCapsule protocol (``__arrow_c_stream__``) for the same data as
    `get_data()`, so ``pyarrow.table(message)`` or ``polars.from_arrow(message)`` work directly.

    Messages of one reader can be used from several threads at the same time (see `GribReader.map`).

    The old camelCase names (``getData``, ``getParameterId`` ...) are kept as aliases of the snake_case methods.
    """

    __slots__ = ("_core", "_reader")

    def __init__(self, core_message: _core.GribMessage, reader: GribReader) -> None:
        self._core = core_message
        # keeps the reader (and its file / location caches) alive as long as the message
        self._reader = reader

    def get_chrono_date(self) -> datetime.datetime:
        """
        Gets the date / time of the message (the forecast / analysis time).

        Returns
        -------
        datetime.datetime
            Naive datetime holding the UTC wall clock fields.
        """
        return _micros_to_datetime(self._core.getChronoDateMicros())

    def get_obs_date(self) -> datetime.datetime:
        """
        Gets the observation (valid) date / time of the message, i.e. the chrono date plus the step.

        Returns
        -------
        datetime.datetime
            Naive datetime holding the UTC wall clock fields.
        """
        return _micros_to_datetime(self._core.getObsDateMicros())

    def get_perturbation_number(self) -> int:
        """
        The perturbation number (same thing as the model number).

        Returns
        -------
        int
        """
        return self._core.getModelNumber()

    def get_data(self, *, names: ColumnNames | None = None, longitudes: Longitudes | None = None, missing: Missing | None = None) -> pa.Table:
        """
        Gets the data from the message.

        Parameters
        ----------
        names : {"legacy", "v1"}, optional
            The column names, see `gribtoarrow.set_column_names`; defaults to that setting.
        longitudes : {"normalised", "file", "both"}, optional
            The longitude of the grid point: in [-180, 180) (``"normalised"``), as the file stores it (``"file"``), or
            normalised plus the file's in an extra column (``"both"``); see `gribtoarrow.set_longitudes`, whose setting
            is the default.
        missing : {"null", "file"} or float, optional
            What a point missing under a bitmap holds: null (``"null"``, the default), the message's ``missingValue``
            (``"file"``) or the number given; see `gribtoarrow.get_defaults` for where the default comes from.

        Returns
        -------
        pyarrow.Table
            Three columns: the value, the latitude and the longitude of every grid point (``Values``,
            ``Latitudes``, ``Longitudes``; ``value``, ``latitude``, ``longitude`` with ``names="v1"``).
        """
        return _names.apply(
            _to_table(self._core.getData()),
            _names.resolve(names, self._reader),
            _longitudes.resolve(longitudes, self._reader),
            self._missing_value(missing),
        )

    def _missing_value(self, missing: Missing | None) -> float | None:
        """What this message's missing points are replaced with in a table (None: they stay null): see the ``missing``
        setting. ``"file"`` is the message's ``missingValue``."""
        return _missing.replacement(
            _missing.resolve(missing, self._reader),
            lambda: self.get_double_parameter_or_default("missingValue", 9999.0),
        )

    def _h3_grid(self) -> tuple[pa.Array, pa.Array, tuple[int, int] | None]:
        """The points of the whole grid and its 2-D layout (None for reduced / unstructured grids), for
        `gribtoarrow.h3.suggest_h3_resolution`."""
        data = self.get_data(names="legacy", longitudes="file", missing="null")
        return (
            _combine(data.column("Latitudes")),
            _combine(data.column("Longitudes")),
            _layout(self, data.num_rows),
        )

    def _h3_area_km2(self) -> float:
        """The area of the largest cell of the grid, for `gribtoarrow.h3.suggest_h3_resolution`: from the points of a
        regular latitude / longitude grid, ``Dx * Dy`` of a projected one; other grids raise ValueError."""
        grid_type = self.get_string_parameter_or_default("gridType", "")
        if grid_type in ("regular_ll", "regular_gg"):
            lat, lon, shape = self._h3_grid()
            return _h3.grid_cell_area_km2(lat, lon, shape, largest=True)
        if grid_type in ("lambert", "polar_stereographic", "mercator", "lambert_azimuthal_equal_area"):
            dx = self.get_double_parameter_or_default("DxInMetres")
            dy = self.get_double_parameter_or_default("DyInMetres")
            if dx > 0 and dy > 0:  # NaN fails both
                return dx * dy / 1e6
        raise ValueError(
            f"the cell size of a {grid_type!r} grid can not be read from the message: pass an integer h3_resolution "
            "instead of 'auto'"
        )

    def to_numpy_grid(self) -> _grid.Grid:
        """
        The values on their 2-D grid as numpy arrays (needs numpy: ``pip install gribtoarrow[grid]``).

        Row 0 is the northernmost row and column 0 the westernmost, whatever the scanning mode; longitudes are in
        -180..180 (a global 0..360 regular grid is rolled); missing values are NaN. ``lat`` / ``lon`` are 1-D for
        ``regular_ll`` and ``regular_gg``, else 2-D. See `gribtoarrow.Grid`.

        Returns
        -------
        gribtoarrow.Grid
            ``values``, ``lat``, ``lon``, ``grid_type`` and ``crs`` (eccodes ``projString``, None if unavailable).
            It unpacks as ``values, lat, lon = message.to_numpy_grid()``.

        Raises
        ------
        ValueError
            For reduced Gaussian, reduced lat / lon, unstructured and spectral grids, which have no 2-D layout.
        """
        return _numpy_grid(self, self.get_data(names="legacy", longitudes="file", missing="null"))

    def _field_meta(self) -> _gridio.FieldMeta:
        return _field_meta(self)

    def to_xarray(self) -> Any:
        """
        The message as a CF-style `xarray.DataArray` (needs xarray: ``pip install gribtoarrow[xarray]``).

        Built from `to_numpy_grid`. Dims ``("latitude", "longitude")`` with 1-D coordinates for ``regular_ll`` /
        ``regular_gg``, else ``("y", "x")`` with 2-D ``latitude`` / ``longitude`` coordinates. Scalar coordinates:
        ``time`` (reference time), ``step``, ``valid_time`` and the level (named after ``typeOfLevel``). ``name`` is
        the shortName; attrs have ``units``, ``long_name``, ``standard_name`` (when eccodes knows the ``cfName``),
        ``GRIB_paramId``, ``GRIB_shortName``, ``GRIB_gridType`` and ``crs_wkt`` when the CRS is known.

        Raises
        ------
        ValueError
            For grids without a 2-D layout, as `to_numpy_grid`.
        ImportError
            Without xarray.
        """
        return _gridio.to_xarray(self.to_numpy_grid(), self._field_meta())

    def to_geotiff(
        self, path: str | os.PathLike[str], *, cog: bool = False, compress: str = "deflate", nodata: float = math.nan
    ) -> None:
        """
        Writes the message as a float32 single band GeoTIFF (needs rasterio: ``pip install gribtoarrow[geotiff]``).

        Only ``regular_ll`` grids (EPSG:4326, evenly spaced axes) are supported; the band description is the
        shortName and the tags hold paramId, units, typeOfLevel, level, dataDate, dataTime and step.

        Parameters
        ----------
        path : str or os.PathLike
            The file to write.
        cog : bool
            Write a Cloud Optimized GeoTIFF (GDAL's COG driver, else a tiled GeoTIFF with overviews).
        compress : str
            The GDAL compression, ``"deflate"`` by default.
        nodata : float
            The nodata value; missing values are written as NaN when it is NaN (the default).

        Raises
        ------
        NotImplementedError
            For other grids than ``regular_ll``.
        """
        _gridio.to_geotiff(
            self.to_numpy_grid(), self._field_meta(), path, cog=cog, compress=compress, nodata=nodata
        )

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        """Arrow PyCapsule protocol: the same data as `get_data`, with the column names of
        `gribtoarrow.set_column_names` and the longitudes of `gribtoarrow.set_longitudes` (there is no per-call
        argument on a protocol method)."""
        if (
            _names.resolve(None, self._reader) == "legacy"
            and _longitudes.resolve(None, self._reader) == "file"
            and _missing.resolve(None, self._reader) == "null"
        ):
            return self._core.getData().__arrow_c_stream__(requested_schema)
        return self.get_data().__arrow_c_stream__(requested_schema)

    def get_data_with_locations(
        self, *, names: ColumnNames | None = None, longitudes: Longitudes | None = None, missing: Missing | None = None
    ) -> pa.Table:
        """
        Gets the values at the locations given to `GribReader.with_locations` which are within the message.

        Returns
        -------
        pyarrow.Table
            The pass through columns of the locations, followed by parameterId, modelNo, forecast_date,
            datetime, distance, nearestlatitude, nearestlongitude and value; and ``rank`` when
            `GribReader.with_locations` was given ``neighbours`` > 1 (see there for the options). With
            ``names="v1"`` ``nearestlatitude`` / ``nearestlongitude`` are called ``latitude`` / ``longitude``; the
            pass through columns are never renamed, and one called ``latitude`` or ``longitude`` raises ``ValueError``.
        ``nearestlongitude`` is in [-180, 180) unless ``longitudes`` (or `gribtoarrow.set_longitudes`) says
        otherwise; ``"both"`` adds ``nearestfilelongitude`` (``file_longitude`` with ``names="v1"``) after it.
        """
        return _names.apply(
            self._data_with_locations(),
            _names.resolve(names, self._reader),
            _longitudes.resolve(longitudes, self._reader),
            self._missing_value(missing),
        )

    def _data_with_locations(self) -> pa.Table:
        reader = self._reader
        key, data = self._core.getLocationValues()
        nearest = _to_table(data)
        n = nearest.num_rows

        # key < 0: the rows depend on the values of this field (nearest="valid" with several neighbours)
        passthrough = reader._passthrough.get(key) if key >= 0 else None
        if passthrough is None:
            if reader._locations is None:  # pragma: no cover - the core only returns keys once locations are set
                raise ArrowGenericException("No locations have been set on the reader")
            rows = nearest.column("row_index").combine_chunks()
            passthrough = reader._locations.take(rows)
            if key >= 0:
                # normalised once, like the longitudes of a grid (see `_longitudes.share`). Before the table: a thread that
                # finds the table takes it that the longitudes are shared
                shared = _longitudes.share(nearest.column("nearestlongitude"))
                if shared is not None:
                    reader._nearest_longitudes.setdefault(key, shared)
                # several threads may get here for the same grid: they build identical tables, the first one wins
                passthrough = reader._passthrough.setdefault(key, passthrough)

        values = nearest.column("value")
        conversion = reader._conversions.get(self._core.getParameterId())
        if conversion is not None:
            operation, operand = conversion
            values = operation(values, pa.scalar(operand, pa.float64()))

        tail = [
            ("distance", nearest.column("distance")),
            ("nearestlatitude", nearest.column("nearestlatitude")),
            ("nearestlongitude", nearest.column("nearestlongitude")),
            ("value", values),
        ]
        if "rank" in nearest.column_names:
            tail.append(("rank", nearest.column("rank")))
        scale = 1.0
        if conversion is not None:  # what one degree has become: 1.8 after a multiplication by 1.8
            one, none = (operation(pa.scalar(x), pa.scalar(operand, pa.float64())).as_py() for x in (1.0, 0.0))
            scale = one - none
        return reader._finish_located(self._located_table(passthrough, n, tail), self, scale)

    def _located_table(self, passthrough: pa.Table, n: int, tail: list[tuple[str, Any]]) -> pa.Table:
        """The pass through columns, parameterId, modelNo, forecast_date, datetime, then `tail` (shared by
        `get_data_with_locations` and `get_data_in_shapes`)."""
        core = self._core
        head = (core.getParameterId(), core.getModelNumber(), core.getChronoDateMicros(), core.getObsDateMicros())
        return located_columns(passthrough, n, head, tail)

    def get_data_in_shapes(self, *, names: ColumnNames | None = None, longitudes: Longitudes | None = None, missing: Missing | None = None) -> pa.Table:
        """
        Gets the values at the grid points inside the shapes given to `GribReader.with_shapes`.

        Returns
        -------
        pyarrow.Table
            ``shape_id`` (uint32), ``shape`` (the label, dictionary encoded), ``fraction`` (float32, only with
            ``cells="fraction"``), the requested shape properties, then parameterId, modelNo, forecast_date,
            datetime, latitude, longitude (the grid point) and value (null where missing, conversions applied).
            One row per (shape, grid point), ordered by shape and then the order of the grid points.
            These names are also those of ``names="v1"`` (the argument is accepted for consistency).
            ``longitude`` is in [-180, 180) unless ``longitudes`` (or `gribtoarrow.set_longitudes`) says otherwise;
            ``"both"`` adds ``file_longitude`` after it.
        """
        return _names.apply(
            self._data_in_shapes(),
            _names.resolve(names, self._reader),
            _longitudes.resolve(longitudes, self._reader),
            self._missing_value(missing),
        )

    def _data_in_shapes(self) -> pa.Table:
        reader = self._reader
        selection = reader._shapes
        if selection is None:
            raise ArrowGenericException("No shapes have been set on the reader: use with_shapes")
        key, data = self._core.getLocationValues()
        points = _to_table(data)
        n = points.num_rows

        passthrough = reader._passthrough.get(key)
        if passthrough is None:
            rows = points.column("row_index").combine_chunks()
            passthrough = selection.passthrough.take(rows)
            if selection.cells == "fraction":
                passthrough = passthrough.add_column(2, "fraction", points.column("fraction"))
            passthrough = reader._passthrough.setdefault(key, passthrough)

        values = points.column("value")
        conversion = reader._conversions.get(self._core.getParameterId())
        if conversion is not None:
            operation, operand = conversion
            values = operation(values, pa.scalar(operand, pa.float64()))
        return self._located_table(
            passthrough,
            n,
            [
                ("latitude", points.column("nearestlatitude")),
                ("longitude", points.column("nearestlongitude")),
                ("value", values),
            ],
        )

    def get_codes_handle_address(self) -> str:
        """Address of the underlying eccodes handle.

        Returns
        -------
        str
        """
        return self._core.getCodesHandleAddress()

    def get_object_address(self) -> str:
        """Address of the underlying message object.

        Returns
        -------
        str
        """
        return self._core.getObjectAddress()

    def get_parameter_id(self) -> int:
        """The paramId (parameterId) of the message.

        Returns
        -------
        int
        """
        return self._core.getParameterId()

    def get_grib_message_id(self) -> int:
        """The index of the message in the file, e.g. 0 for the first message.

        Returns
        -------
        int
        """
        return self._core.getGribMessageId()

    def get_model_number(self) -> int:
        """The model / perturbation number.

        Returns
        -------
        int
        """
        return self._core.getModelNumber()

    def get_step(self) -> int:
        """The step interval, e.g. 3 (often useful together with `get_step_units`).

        Returns
        -------
        int
        """
        return self._core.getStep()

    def get_step_units(self) -> str:
        """The step units, e.g. h, d, m.

        Returns
        -------
        str
        """
        return self._core.getStepUnits()

    def get_step_range(self) -> str:
        """The step range, e.g. ``0-6`` for an accumulation over the first 6 steps, or ``3`` for an instantaneous
        field.

        Returns
        -------
        str
        """
        return self._core.getStepRange()

    def get_short_name(self) -> str:
        """The short name, e.g. tcc (total cloud cover) or tp (total precipitation).

        Returns
        -------
        str
        """
        return self._core.getShortName()

    def get_date(self) -> str:
        """The date of the message as a string, e.g. '20240315'.

        If you do not want any conversion use `get_chrono_date`, which returns a datetime.

        Returns
        -------
        str
        """
        return self._core.getDate()

    def get_data_type(self) -> str:
        """The dataType of the message as a string, e.g. 'pf'.

        Returns
        -------
        str
        """
        return self._core.getDataType()

    def get_time(self) -> str:
        """The time of the message as a string, e.g. '0000'.

        If you do not want any conversion use `get_chrono_date`, which returns a datetime.

        Returns
        -------
        str
        """
        return self._core.getTime()

    def get_date_numeric(self) -> int:
        """The date as a number, e.g. 20240315.

        If you do not want any conversion use `get_chrono_date`, which returns a datetime.

        Returns
        -------
        int
        """
        return self._core.getDateNumeric()

    def get_time_numeric(self) -> int:
        """The time as a number, e.g. 0 or 1200.

        If you do not want any conversion use `get_chrono_date`, which returns a datetime.

        Returns
        -------
        int
        """
        return self._core.getTimeNumeric()

    def get_latitude_of_first_point(self) -> float:
        """The latitude of the first point in the message.

        Returns
        -------
        float
        """
        return self._core.getLatitudeOfFirstPoint()

    def get_longitude_of_first_point(self) -> float:
        """The longitude of the first point in the message.

        Returns
        -------
        float
        """
        return self._core.getLongitudeOfFirstPoint()

    def get_latitude_of_last_point(self) -> float:
        """The latitude of the last point in the message.

        Returns
        -------
        float
        """
        return self._core.getLatitudeOfLastPoint()

    def get_longitude_of_last_point(self) -> float:
        """The longitude of the last point in the message.

        Returns
        -------
        float
        """
        return self._core.getLongitudeOfLastPoint()

    def get_grid_definition_template_number(self) -> int:
        """The grid definition template number.

        Returns
        -------
        int
        """
        return self._core.getGridDefinitionTemplateNumber()

    def i_scans_negatively(self) -> bool:
        """Whether the i (x) direction scans negatively in the grid.

        Returns
        -------
        bool
        """
        return self._core.iScansNegatively()

    def j_scans_positively(self) -> bool:
        """Whether the j (y) direction scans positively in the grid.

        Returns
        -------
        bool
        """
        return self._core.jScansPositively()

    def get_edition_number(self) -> int:
        """The GRIB edition, e.g. 1 or 2.

        Returns
        -------
        int
        """
        return self._core.getEditionNumber()

    def get_numeric_parameter_or_default(self, parameter_name: str, default_value: int = -9999) -> int:
        """
        Gets an integer key of the message, or a default if the key is missing.

        Parameters
        ----------
        parameter_name : str
            The eccodes key, e.g. ``"step"``.
        default_value : int, default -9999
            Returned when the key is missing.

        Returns
        -------
        int
        """
        return self._core.getNumericParameterOrDefault(parameter_name, default_value)

    def get_double_parameter_or_default(self, parameter_name: str, default_value: float = math.nan) -> float:
        """
        Gets a floating point key of the message, or a default if the key is missing.

        Parameters
        ----------
        parameter_name : str
            The eccodes key, e.g. ``"average"``.
        default_value : float, default nan
            Returned when the key is missing.

        Returns
        -------
        float
        """
        return self._core.getDoubleParameterOrDefault(parameter_name, default_value)

    def get_string_parameter_or_default(self, parameter_name: str, default_value: str = "") -> str:
        """
        Gets a key of the message as a string, or a default if the key is missing.

        Parameters
        ----------
        parameter_name : str
            The eccodes key, e.g. ``"gridType"``.
        default_value : str, default ""
            Returned when the key is missing.

        Returns
        -------
        str
        """
        return self._core.getStringParameterOrDefault(parameter_name, default_value)

    def try_get_key(self, parameter_name: str) -> int | float | str | None:
        """
        Gets a key of the message with its native type, or None if the key is missing.

        Parameters
        ----------
        parameter_name : str
            The eccodes key, e.g. ``"gridType"``.

        Returns
        -------
        int or float or str or None
        """
        return self._core.tryGetKey(parameter_name)


    # The properties of the `gribtoarrow.Field` protocol: the same names for every format. A missing key gives None.

    @property
    def variable(self) -> str:
        """The short name (``shortName``), e.g. ``2t``."""
        return self._core.getShortName()

    @property
    def level(self) -> float | None:
        """The ``level`` key (e.g. 500 for 500 hPa), None if the message has none."""
        value = self.try_get_key("level")
        return float(value) if isinstance(value, (int, float)) else None

    @property
    def level_type(self) -> str | None:
        """The ``typeOfLevel`` key, e.g. ``isobaricInhPa`` or ``surface``; None if missing."""
        value = self.try_get_key("typeOfLevel")
        return value if isinstance(value, str) else None

    @property
    def valid_time(self) -> datetime.datetime:
        """The time the data are valid for (reference time plus step); naive datetime holding UTC."""
        return self.get_obs_date()

    @property
    def reference_time(self) -> datetime.datetime | None:
        """The ``dataDate`` / ``dataTime`` of the message (the analysis / run time); naive datetime holding UTC."""
        return self.get_chrono_date()

    @property
    def step(self) -> int | None:
        """The step, in the unit of `get_step_units` (hours for most files)."""
        return self._core.getStep()

    @property
    def start_step(self) -> int | None:
        """The start of the time window (``startStep``), in the unit of `get_step_units`: 0 for an accumulation
        ``0-6``, 6 for ``6-12``; equal to `step` for instantaneous fields."""
        return self._core.getStartStep()

    @property
    def step_type(self) -> str | None:
        """The statistic over the time window (ecCodes ``stepType``): ``instant``, ``accum``, ``avg``, ``max``,
        ``min`` ..."""
        return self._core.getStepType()

    @property
    def member(self) -> int | None:
        """The ``perturbationNumber`` (ensemble member), None for messages which are not part of an ensemble."""
        for key in ("perturbationNumber", "number"):
            value = self.try_get_key(key)
            if isinstance(value, int):
                return value
        return None

    @property
    def units(self) -> str | None:
        """The ``units`` key, e.g. ``K``; None if missing."""
        value = self.try_get_key("units")
        return value if isinstance(value, str) else None

    @property
    def grid_id(self) -> str:
        """An identifier of the grid: the md5 of the grid section (``md5GridSection``, ``md5Section3`` for GRIB2,
        ``md5Section2`` for GRIB1). Messages with the same ``grid_id`` have the same coordinates."""
        for key in ("md5GridSection", "md5Section3", "md5Section2"):
            value = self.try_get_key(key)
            if isinstance(value, str) and value:
                return value
        return ""

    def __repr__(self) -> str:
        return f"<GribMessage id={self._core.getGribMessageId()} at {self._core.getObjectAddress()}>"

    # camelCase aliases (the pre-snake_case API); the same function objects as the snake_case methods
    getChronoDate = get_chrono_date
    getObsDate = get_obs_date
    getPerturbationNumber = get_perturbation_number
    getData = get_data
    getDataWithLocations = get_data_with_locations
    getDataInShapes = get_data_in_shapes
    # These camelCase aliases are wrappers, not plain aliases, so the old keyword names (parameterName, defaultValue) still work
    def getNumericParameterOrDefault(self, parameterName: str, defaultValue: int = -9999) -> int:  # noqa: N802, N803
        """Alias of :meth:`get_numeric_parameter_or_default`."""
        return self.get_numeric_parameter_or_default(parameterName, defaultValue)

    def getDoubleParameterOrDefault(self, parameterName: str, defaultValue: float = math.nan) -> float:  # noqa: N802, N803
        """Alias of :meth:`get_double_parameter_or_default`."""
        return self.get_double_parameter_or_default(parameterName, defaultValue)

    def getStringParameterOrDefault(self, parameterName: str, defaultValue: str = "") -> str:  # noqa: N802, N803
        """Alias of :meth:`get_string_parameter_or_default`."""
        return self.get_string_parameter_or_default(parameterName, defaultValue)

    def tryGetKey(self, parameterName: str) -> int | float | str | None:  # noqa: N802, N803
        """Alias of :meth:`try_get_key`."""
        return self.try_get_key(parameterName)

    getCodesHandleAddress = get_codes_handle_address
    getObjectAddress = get_object_address
    getParameterId = get_parameter_id
    getGribMessageId = get_grib_message_id
    getModelNumber = get_model_number
    getStep = get_step
    getStepUnits = get_step_units
    getStepRange = get_step_range
    getShortName = get_short_name
    getDate = get_date
    getDataType = get_data_type
    getTime = get_time
    getDateNumeric = get_date_numeric
    getTimeNumeric = get_time_numeric
    getLatitudeOfFirstPoint = get_latitude_of_first_point
    getLongitudeOfFirstPoint = get_longitude_of_first_point
    getLatitudeOfLastPoint = get_latitude_of_last_point
    getLongitudeOfLastPoint = get_longitude_of_last_point
    getGridDefinitionTemplateNumber = get_grid_definition_template_number
    iScansNegatively = i_scans_negatively
    jScansPositively = j_scans_positively
    getEditionNumber = get_edition_number


class _ShapeSelection(NamedTuple):
    """What ``with_shapes`` sets on a reader."""

    shape_set: _shapes.ShapeSet
    #: one row per shape: shape_id (uint32), shape (dictionary<int32, utf8>), the properties asked for
    passthrough: pa.Table
    if_empty: Literal["nearest", "skip"]
    cells: Literal["centre", "touched", "fraction"]


_SHAPES_AND_LOCATIONS = "with_shapes and with_locations can not be used together on one reader: use one reader for each"


def _shape_passthrough(shape_set: _shapes.ShapeSet) -> pa.Table:
    """The pass through columns of the shapes: ``shape_id``, ``shape`` and the properties."""
    labels = shape_set.labels
    unique = list(dict.fromkeys(labels))
    position = {label: i for i, label in enumerate(unique)}
    shape = pa.DictionaryArray.from_arrays(
        pa.array([position[label] for label in labels], pa.int32()), pa.array(unique, pa.string())
    )
    columns = {"shape_id": pa.array(range(len(labels)), pa.uint32()), "shape": shape}
    table = pa.table(columns)
    props = shape_set.properties
    for name in props.column_names:
        table = table.append_column(name, props.column(name))
    return table


def _cells_code(cells: str) -> int:
    return ("centre", "touched", "fraction").index(cells)


_M = TypeVar("_M", bound=Callable[..., Any])


def _recorded(method: _M) -> _M:
    """Records a configuring call (``with_locations`` ...) so that `_replay_into` can configure another reader alike:
    the readers of the other files a derived field reads from. Calls made by another configuring method are not
    recorded again."""

    @functools.wraps(method)
    def wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
        self._check_call(name, args, kwargs)
        depth = self.__dict__.get("_recording", 0)
        self._recording = depth + 1
        try:
            result = method(self, *args, **kwargs)
        finally:
            self._recording = depth
        if depth == 0:
            self._replay.append((name, args, kwargs))
        return result

    name: str = getattr(method, "__name__")
    return cast(_M, wrapper)



class _ReaderPass(Iterator[_F]):
    """One pass over a reader's fields, from `_BaseReader.__iter__`; it is its own iterator."""

    __slots__ = ("_reader", "generation", "_state")

    def __init__(self, reader: _BaseReader[_F], generation: int, state: Any) -> None:
        self._reader: _BaseReader[_F] | None = reader
        self.generation = generation
        self._state = state  # the plan of with_derived, or None

    def __iter__(self) -> _ReaderPass[_F]:
        return self

    def __next__(self) -> _F:
        reader = self._reader
        if reader is None:
            raise StopIteration
        if reader._pass_generation != self.generation:
            raise RuntimeError(
                "this pass of the reader was abandoned: a later iter(reader) (a for loop, list(), to_table() ...) "
                "rewound the reader"
            )
        state = self._state
        while True:
            if state is not None and state.queue:
                field = state.queue.popleft()
            else:
                try:
                    field = reader._next_field()
                except StopIteration:
                    # The derived state refers to the reader (and to the readers of other files): keeping it after
                    # the iteration would make a cycle, freed only when the garbage collector runs, which holds the
                    # grids of every finished reader meanwhile. Derived fields already yielded keep it alive.
                    self._state = None
                    self._reader = None
                    raise
                if state is not None and not state.after(field):
                    continue  # original="drop": the derived fields (queued) take its place
            if all(predicate(field) for predicate in reader._predicates):
                return field

class _BaseReader(Generic[_F]):
    """
    What is not specific to one file format: iteration with ``where`` filtering, the parallel `map`, `to_table`
    and `to_parquet`, and the locations / conversions tables.

    A format supplies, in a subclass:

    * `_start_iteration` and `_next_field`: enumerate the fields (``_next_field`` raises ``StopIteration``);
    * `_field_table`: the decoded rows of one field with its identifying columns, as in `to_table`;
    * `_empty_grid_table` (and `_identity_types` if they differ): the columns of `to_table` when no field matched;
    * `_apply_locations`: hand the (already validated) lat / lon columns to the decoder;
    * `_raw_key`: the value of a format specific key of a field, for ``where(<key>=...)``.
    """

    _locations: pa.Table | None
    _shapes: _ShapeSelection | None
    _location_options: LocationOptions
    #: with ``local_time``: (surrogate_key, timezone) of every location, the timezone looked up once per location
    _location_zones: tuple[pa.Array, pa.Array] | None
    #: with ``height``: the correction of the 2 m temperature
    _height: _height_correction.HeightCorrection | None
    #: parameterId -> (pyarrow.compute function, operand)
    _conversions: dict[int, tuple[Callable[..., Any], float]]
    #: predicates added by `where`, all of which must hold for a field to be yielded
    _predicates: list[Callable[[_F], bool]]

    #: whether ``geometry="polygon"`` (the cells of a whole grid) is available: GRIB messages know their grid layout
    _cell_polygons: bool = False

    def _init_state(
        self,
        longitudes: Longitudes | None = None,
        names: ColumnNames | None = None,
        missing: Missing | None = None,
        variable_names: VariableNames | None = None,
    ) -> None:
        #: the reader's own settings (see `_settings`): only those given. Readers made from this one copy it.
        self._own_settings: dict[str, Any] = _settings.reader_settings(longitudes, names, missing, variable_names)
        self._cells: dict[tuple[str, str, int], pa.Array] = {}
        # map() builds the cell table of several messages at once: the cache is read and changed under this lock
        self._cells_lock = threading.Lock()
        # h3_resolution="auto": the resolution of each grid (by grid_id), found once; map() asks from several threads
        self._h3_auto: dict[str, int] = {}
        self._h3_lock = threading.Lock()
        # h3_method="conservative": the overlap weights of the last grids (at most 2), built once under this lock
        self._h3_weights_cache: dict[tuple[str, int], Any] = {}
        self._h3_weights_lock = threading.Lock()
        self._locations = None
        self._shapes = None
        self._location_options = location_options("cell", None, 1, None)
        self._location_zones = None
        self._height = None
        self._conversions = {}
        self._predicates = []
        self._where_names: list[str] = []
        # with_derived: the derivations (the plan of an iteration is held by its pass)
        self._derived: Any = None
        # passes: each iter() starts one; only the latest may advance. The pass next(reader) uses (deprecated).
        self._pass_generation = 0
        self._current_pass: _ReaderPass[_F] | None = None
        # the configuring calls, replayed on the readers of other files that derived fields read from
        self._replay: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []

    # ---- summary -----------------------------------------------------------------------------------------------

    #: sections of the summary which do not apply to the format
    _summary_hide: tuple[str, ...] = ()
    _summary_noun: str = "message"
    #: `repr` scans at most this many messages; a bigger file shows a note until `summary` is called
    _SUMMARY_REPR_LIMIT = 100_000

    def _source_name(self) -> str:
        return type(self).__name__

    def _summary_title(self) -> str:
        return self._source_name()

    def _summary_fields(self) -> Iterator[_F]:
        """The fields the summary reads, those kept by ``where``."""
        predicates = list(self._predicates)
        return (f for f in self._enumerate_for_summary() if all(p(f) for p in predicates))

    def _enumerate_for_summary(self) -> Iterator[_F]:
        """Every field of the format, in a way that leaves an iteration in progress alone."""
        raise NotImplementedError

    def _cheap_to_scan(self) -> bool:
        """Whether `repr` may scan the headers (it must have no side effect on the reader)."""
        return True

    def summary(self) -> Summary:
        """
        A header-only summary of the messages kept by ``where``: parameters, levels, times, grids and diagnostics
        about oddities (mixed editions or grids, duplicates, accumulations next to rates ...). No values are decoded.

        Cached until ``where`` is called again. ``print(reader.summary())`` shows the text report; ``.diagnostics``
        lists every diagnostic, ``.to_tables()`` gives Arrow tables.

        For a file, its headers are read through a second reader, so an iteration in progress is not touched. A
        reader over memory (``from_bytes``, ``from_url``) has no second handle: the scan rewinds it, so this raises
        RuntimeError while it is being iterated.
        """
        return self._summary_cached(None)

    def browse(self, **kwargs: Any) -> Any:
        """
        Open an interactive browser on the decoded rows (``to_table(**kwargs)``). In a terminal: scroll, filter with
        ``/`` and sort with ``s`` / ``S`` (needs ``pip install 'gribtoarrow[tui]'``). In a Jupyter notebook or marimo
        it returns a table widget (needs ``pip install 'gribtoarrow[notebook]'``): put it last in a cell. ``ui``
        (``"auto"``, ``"terminal"`` or ``"notebook"``), ``columns`` and ``filter`` are described in `browse`.
        """
        from ._browse import browse

        return browse(self, **kwargs)

    def _summary_cached(self, limit: int | None) -> Summary:
        key = tuple(id(p) for p in self._predicates)
        cached = getattr(self, "_summary_cache", None)
        if cached is not None and cached[0] == key:
            return cached[1]
        result = summarize_reader(self, limit=limit)
        self._summary_cache = (key, result)
        return result

    def _summary_or_none(self) -> Summary | None:
        """The summary for `repr`: None where scanning is not cheap or not safe (a big file, a reader in memory)."""
        if not self._cheap_to_scan():
            return None
        # a file found too big is remembered (per where state and limit): only the first repr reads the headers
        key = (tuple(id(p) for p in self._predicates), self._SUMMARY_REPR_LIMIT)
        if getattr(self, "_summary_too_big", None) == key:
            return None
        try:
            return self._summary_cached(self._SUMMARY_REPR_LIMIT)
        except TooManyMessages:
            self._summary_too_big = key
            return None

    def __repr__(self) -> str:
        try:
            summary = self._summary_or_none()
        except Exception:
            summary = None
        return self._plain_repr() if summary is None else str(summary)

    def _plain_repr(self) -> str:
        return f"<{self._source_name()}; call .summary() to list its contents>"

    def _repr_html_(self) -> str | None:
        try:
            summary = self._summary_or_none()
            return None if summary is None else summary._repr_html_()
        except Exception:
            return None

    # hooks of the formats

    def _start_iteration(self) -> None:
        raise NotImplementedError

    def _next_field(self) -> _F:
        """The next field, raising ``StopIteration`` at the end."""
        raise NotImplementedError

    def _format_field_table(self, field: _F, with_locations: bool, missing: Missing = "null") -> pa.Table:
        """The rows of a field of the format with the identifying columns of `to_table` in front. Points missing under
        a bitmap are null unless ``missing`` (a resolved setting) says otherwise."""
        raise NotImplementedError

    def _field_table(
        self,
        field: _F,
        with_locations: bool,
        missing: Missing = "null",
        identity_columns: bool = False,
        namer: _variables.Namer | None = None,
    ) -> pa.Table:
        """The rows `to_table` writes for a field (a derived one too), with a ``derived`` column when
        ``with_derived`` is set, and the run and member columns when ``identity_columns`` is. Missing points are null
        (what the derived fields and windows compute with) unless ``missing`` (a resolved setting, see
        `gribtoarrow._missing`) says otherwise. ``namer`` adds the ``variable`` and ``units`` columns."""
        from ._derived import DerivedField, mark

        if isinstance(field, DerivedField):
            table = field._table(self, with_locations, missing)
        else:
            table = self._format_field_table(field, with_locations, missing)
        if identity_columns:
            table = self._with_identity_columns(table, field._source() if isinstance(field, DerivedField) else field)
        if namer is not None:
            table = _variables.add_columns(table, *self._named(field, with_locations, namer))
        return table if self._derived is None else mark(table, isinstance(field, DerivedField))

    def _parameter_of(self, field: Any) -> tuple[int | None, _variables.Parameter | None, str]:
        """The paramId of a field of the format (None if it has none), its parameter in the table of names, and how a
        warning calls it."""
        param_id = field.try_get_key("paramId") or None
        numbers = [field.try_get_key(k) for k in ("discipline", "parameterCategory", "parameterNumber")]
        parameter = _variables.find(param_id, field.try_get_key("centre"), *numbers)
        if param_id is not None:
            return param_id, parameter, f"{field.variable} (paramId {param_id})"
        shown = "-".join("?" if n is None else str(n) for n in numbers)
        return None, parameter, f"{field.variable} (discipline-category-number {shown})"

    def _named(self, field: Any, with_locations: bool, namer: _variables.Namer) -> tuple[str, str | None]:
        """The ``variable`` and ``units`` of the rows of a field (a derived one too)."""
        from ._derived import DerivedField

        derived = isinstance(field, DerivedField)
        source: Any = field._source() if derived else field
        param_id, parameter, label = self._parameter_of(source)
        converted = with_locations and param_id in self._conversions
        short_name, shown = field.variable, cast("str | None", label)
        units = self._units_of(field)
        if derived:
            changed, own_id = field._param_id
            if changed or short_name != source.variable:  # a parameter of its own (a rate, a mean, a degree day)
                param_id, parameter, shown = own_id, _variables.find(own_id), short_name
            if field._derivation.short_name is not None:
                parameter, shown = None, None  # the name the user gave it
            converted = converted and field._derivation.units is None
        elif units is None and parameter is not None and parameter.short_name is None:
            units = parameter.units  # ecCodes knows neither its name nor its units
        return namer.name(short_name, param_id, parameter, shown), None if converted else units

    def _units_of(self, field: Any) -> str | None:
        units = field.units
        return None if units is None or units.split(" ")[0] == "unknown" else units  # "unknown": of ecCodes

    def _with_identity_columns(self, table: pa.Table, field: _F | None = None) -> pa.Table:
        """``table`` with the ``forecast_date`` and ``modelNo`` columns (the types of the location results) after
        ``datetime``, for those it does not have already (the location and shape results do). ``field``: the field the
        rows are of; None for a table with no rows. Null where the reader does not know the run or the member."""
        missing = [n for n in IDENTITY_COLUMNS if n not in table.column_names]
        if not missing:
            return table
        known = {} if field is None else self._export_message(field)
        n = table.num_rows
        at = table.column_names.index("datetime") + 1 if "datetime" in table.column_names else table.num_columns
        for offset, name in enumerate(missing):
            value = known.get(name)
            table = table.add_column(at + offset, name, repeat(value, IDENTITY_COLUMNS[name], n))
        return table

    def _check_call(self, name: str, args: tuple[Any, ...], kwargs: dict[str, Any]) -> None:
        """Called before every configuring call (``with_locations`` ...) changes anything, with its arguments: a
        reader which can tell that the call can not work (a `TableReader`, from its columns) raises here."""

    def _plan_terminal(self, name: str, arguments: dict[str, Any]) -> None:
        """Called at the start of `to_table` and `to_parquet` with the arguments that matter to what they read."""

    def _replay_into(self, other: Any) -> None:
        """Configures ``other`` (a reader of another file) with this reader's locations, shapes and conversions."""
        other._own_settings = dict(self._own_settings)
        for name, args, kwargs in self._replay:
            if name == "with_locations" and self._height is not None and "height" in kwargs:
                kwargs = {**kwargs, "model_height": self._height}  # read already: the other file may not have it
            getattr(other, name)(*args, **kwargs)

    def with_derived(
        self: _R,
        *derivations: Any,
        original: Literal["retain", "drop"] = "retain",
        search: Any = None,
    ) -> _R:
        """
        Adds derived fields to the fields this reader yields: de-accumulated amounts, time-weighted means or max / min
        over windows, computed from the fields of the same variable, level, member, grid and run.

        Parameters
        ----------
        *derivations
            Made by `gribtoarrow.deaccumulated`, `gribtoarrow.averaged` or `gribtoarrow.combined_extremes`.
        original : "retain" or "drop", default "retain"
            Keep the fields the derived ones are computed from, or yield only the derived ones in their place (other
            variables are yielded either way). With "retain", a window which is a field of the source (a GFS
            ``0-3``) is yielded once, as the field.
        search : "directory", "file", or paths / glob patterns, default "directory" ("file" for a reader of several files)
            Where to look for the fields a window needs that this file lacks (GFS and HRRR publish one file per step):
            the GRIB files of the same directory whose first message is of the same run and centre, this file only,
            or the given files. A reader of several files looks in all of them anyway.

        Returns
        -------
        This reader, so calls can be chained.

        Notes
        -----
        When iteration starts (`__iter__`, `map`, `to_table`, `to_parquet`) the headers are scanned without decoding
        and the windows planned; a window which can't be computed raises then (see ``on_gap``). Iteration then follows
        the file: each derived field comes right after the field its window ends on, and decodes its inputs only when
        its data are asked for, so nothing is held between fields. Derived fields have ``derived = True``; tables get a
        ``derived`` column, and a null ``message_id`` for derived rows.
        """
        from . import _derived

        if search is None:
            search = "directory" if getattr(self, "_files", None) is None else "file"
        self._derived = _derived.configure(derivations, original, search)
        return self

    def _prepare_derived(self) -> Any:
        if self._derived is None:
            return None
        from ._derived import DerivedState

        state = DerivedState(self, self._derived)
        if hasattr(self, "_core") and hasattr(self._core, "messageAt"):
            state.prepare_grib()
        else:
            state.prepare_zarr()
        return state

    def _empty_grid_table(self) -> pa.Table:
        """The result of `to_table` without locations or shapes when no field matched."""
        raise NotImplementedError

    def _identity_types(self) -> dict[str, pa.DataType]:
        """The types of the identifying columns that `_field_table` puts in front of the data."""
        return _ID_FIELDS

    def _empty_table(self, with_locations: bool) -> pa.Table:
        """What `_field_table` gives, with no rows and without reading any field: the result of `to_table` when no
        field matched, with the same columns as when one did."""
        if not with_locations or not self._selects_points():
            return self._empty_grid_table()
        identity = {name: pa.array([], t) for name, t in self._identity_types().items()}
        return _prepend_identity(self._empty_selection(), identity)

    def _empty_selection(self) -> pa.Table:
        """`get_data_with_locations` / `get_data_in_shapes` (legacy names) with no rows."""
        shapes = self._shapes
        if shapes is not None:
            passthrough = shapes.passthrough.slice(0, 0)
            if shapes.cells == "fraction":
                passthrough = passthrough.add_column(2, "fraction", pa.array([], FRACTION_TYPE))
            tail = dict(SHAPE_TAIL)
        else:
            assert self._locations is not None
            passthrough = self._locations.slice(0, 0)
            tail = dict(LOCATION_TAIL)
            if self._location_options.rank:
                tail["rank"] = RANK_TYPE
        table = located_columns(
            passthrough, 0, (None, None, None, None), [(name, pa.array([], t)) for name, t in tail.items()]
        )
        return table if shapes is not None else self._finish_located(table, None)

    def _apply_locations(self, lat: pa.Array, lon: pa.Array, options: LocationOptions) -> None:
        raise NotImplementedError

    def _apply_shapes(self, shape_set: _shapes.ShapeSet, if_empty: str, cells: str) -> None:
        raise NotImplementedError

    def _raw_key(self, field: _F, name: str) -> Any:
        """The value of a format specific key of ``field`` (None if it has none)."""
        raise NotImplementedError

    def _selects_points(self) -> bool:
        """Locations or shapes are set: the fields give the rows of the selection instead of the whole grid."""
        return self._locations is not None or self._shapes is not None

    def _field_id(self, field: _F) -> int:
        """A number which identifies the field within the source (the ``message_id`` of `to_table`)."""
        raise NotImplementedError

    def _export_grid(self, field: _F) -> dict[str, Any] | None:
        """What ``to_parquet`` records of the grid of ``field`` (`_gridmeta`): ``gridType``, ``Ni``, ``Nj`` (the shape
        of the rows is ``(Nj, Ni)``) and ``radius_km`` (the earth radius of the distances), each None if unknown. None:
        the field has nothing to record."""
        return None

    def _export_message(self, field: _F) -> dict[str, Any]:
        """What ``to_parquet`` records of the identity of ``field`` which the columns of ``to_table`` do not hold:
        ``forecast_date`` (datetime or None) and ``modelNo`` (int or None), as `get_data_with_locations` gives them."""
        return {}

    @_recorded
    def with_locations(
        self: _R,
        locations: TableLike,
        *,
        nearest: Literal["cell", "valid"] = "cell",
        max_distance: float | None = None,
        neighbours: int = 1,
        interpolate: Literal["idw", "bilinear"] | None = None,
        local_time: bool = False,
        invalid_lat: _coords.InvalidLocationLat = "drop",
        height: str | None = None,
        model_height: Any = None,
        lapse_rate: float = _height_correction.LAPSE_RATE,
    ) -> _R:
        """
        Adds locations which will be filtered in each message.

        Parameters
        ----------
        locations : str, os.PathLike or Arrow-like
            A path to a csv, or anything Arrow-like (pyarrow Table, polars DataFrame, anything exposing
            ``__arrow_c_stream__``) which contains a minimum of 2 columns called lat and lon.
        nearest : {"cell", "valid"}
            ``"cell"`` (default): the value of the nearest grid point, which is null if that point is masked
            (missing). ``"valid"``: the value of the nearest grid point which *has* a value (a coastal station
            whose nearest cell is land gets the nearest sea cell of a sea only field). Evaluated per field, as the
            masks of fields differ; the candidate cells of each location are found once per grid.
        max_distance : float, optional
            Km. Grid points farther than this from a location are never used. Default: no limit, except that
            ``nearest="valid"`` looks at most 75 km. A location with no grid point within the distance still gets a
            row, with null ``distance``, ``nearestlatitude``, ``nearestlongitude`` and ``value`` (rank 1).
        neighbours : int
            How many grid points per location (default 1). With more than one, the output has one row per
            neighbour, nearest first, and an extra last column ``rank``, unless ``interpolate`` is used.
            With ``nearest="valid"`` they are the nearest ``neighbours`` points that have a value.
            A location has fewer rows if fewer grid points are within ``max_distance``.
        interpolate : {"idw", "bilinear"}, optional
            ``"idw"`` needs ``neighbours >= 2``. One row per location with the inverse distance weighted (weights
            ``1 / distance ** 2``) mean of the values of the neighbours that have one (a neighbour at distance 0
            gives its own value); null if none has. There is no ``rank`` column.

            ``"bilinear"``: one row per location with the value interpolated linearly in longitude and latitude between
            the corners of the grid cell around it (``neighbours`` and ``max_distance`` do not apply). For regular and
            reduced lat / lon and Gaussian grids, also across the antimeridian; other grids (projected, rotated,
            unstructured) raise ``ValueError``. The value is null if a corner is masked, or with ``nearest="valid"``
            the weighted mean of the corners which have a value (null if none has; there is no 75 km limit). A corner
            without weight, because the location is on the edge of its cell, does not count. A location without a cell
            around it has a null row.
        local_time : bool
            Default False. If True, two columns are appended last to every location result: ``timezone`` (utf8,
            the IANA name of the zone of the location's own ``lat`` / ``lon``, null if there is none, e.g.
            ``"Europe/London"`` or ``"Etc/GMT+3"`` at sea) and ``local_datetime`` (timestamp[us], naive, the row's
            ``datetime`` (UTC) as wall time in that zone). The zone is looked up once per location, so every row
            of a location (``neighbours``, ``interpolate``, null rows) has the same ``timezone``. Needs the optional
            dependency tzfpy (``pip install "gribtoarrow[timezones]"``), so a missing tzfpy raises ImportError here.
        invalid_lat : {"drop", "raise", "clamp"}
            What to do with a location whose latitude is outside [-90, 90] (a bad row, or coordinates in another
            system). ``"drop"`` (default): it finds no grid point, so it has no rows, like a location outside the
            grid. ``"raise"``: `with_locations` raises ``ValueError`` giving how many there are and the first one.
            ``"clamp"``: the latitude is moved to +-90 for the lookup (the ``lat`` column keeps your value).
            Longitudes need no option: any value is wrapped (see `normalise_lonlat`), so -0.13 and 359.87 are
            the same place.
        height : str, optional
            The column of the locations with their height in metres (see `gribtoarrow.add_heights`). The **2 m
            temperature** is then corrected for the difference from the height of the model's ground, and two columns are
            added after the value: ``uncorrected_value``, as forecast, and ``height_difference``, the height of the location
            minus that of the model (m). Both are null for all other variables, which are not changed. A location without
            a height raises ``ValueError``. Not with ``nearest="valid"``.
        model_height : path, URL or reader, optional
            Where the height of the model's ground is: a source with the field ``orog``, or ``z`` at the surface, of the
            **same model** and grid. Default: this reader's own source (GFS has it in every file). It is read now, whatever
            `where` says. A reader given here must be new; its `where` is followed, and it gets these locations.
        lapse_rate : float, default 6.5
            How many °C colder the air is for each km higher up.

        Returns
        -------
        GribReader
            This reader, so calls can be chained.

        Notes
        -----
        The grib will be filtered by any of the coordinates given by lat and lon which are within the grid of
        the underlying message (the same rule with any option). Any additional columns passed in the table will
        be passed through in the results when `GribMessage.get_data_with_locations` is called. e.g. if you passed
        a table with the columns "LocationName, Country, lat, lon" then the fields LocationName and Country would
        also be present in the results of the message.

        The result schema is the same for GRIB and Zarr. Without options the columns are the pass through columns,
        parameterId, modelNo, forecast_date, datetime, distance, nearestlatitude, nearestlongitude and value, one
        row per location. With the options ``distance`` is the distance in km to the grid point of the row,
        ``nearestlatitude`` / ``nearestlongitude`` are its coordinates and ``value`` its value (all null if there
        is none); with ``interpolate`` they describe the nearest neighbour used. ``rank`` (int32, 1 is the nearest)
        is added last when there are several rows per location. Distances are great circle distances (spherical
        law of cosines, the radius of the grid) as for the nearest point.
        """
        if self._shapes is not None:
            raise ValueError(_SHAPES_AND_LOCATIONS)
        options = location_options(nearest, max_distance, neighbours, interpolate)
        _height_correction.check_arguments(height, model_height, lapse_rate, options.valid)
        lat_policy = _coords.location_policy(invalid_lat)
        if not isinstance(local_time, bool):
            raise TypeError(f"local_time must be True or False, got {local_time!r}")
        if isinstance(locations, (str, os.PathLike)):
            table = _read_csv(locations)
        else:
            table = _to_table(locations)

        _require_columns(table, _LOCATION_FIELDS, " passed locations via arrow")

        if "surrogate_key" not in table.column_names:
            rows = table.num_rows
            if rows > _UINT32_MAX:
                raise ArrowGenericException("Error creating surrogate key Too many locations for a uint32 surrogate key")
            table = table.add_column(0, pa.field("surrogate_key", pa.uint32()), pa.array(range(rows), pa.uint32()))
        table = _cast_columns(table, _LOCATION_FIELDS)

        correction = source = None
        if height is not None:
            if isinstance(model_height, _height_correction.HeightCorrection):  # of the reader this call is replayed from
                correction = model_height
            else:
                correction = _height_correction.prepare(table, height, options, lapse_rate)
                if model_height is not None and model_height is not self:
                    source = _height_correction.open_source(model_height)
        zones = None
        if local_time:
            zones = location_zones(table)
        self._height = None
        self._location_options = options
        # The lookups use the coordinates normalised by `normalise_lonlat` (a latitude outside [-90, 90] follows
        # invalid_lat: dropped as a null latitude, raised naming the column, or clamped). The longitude is wrapped into 0..360, the convention of the nearest point search (it measures
        # distances from the longitude taken to 0..360), so -0.13 and 359.87 find the same grid point. The `lat` / `lon`
        # columns you passed are only passed through, as given.
        lat, lon = _coords.normalise_lonlat(
            table.column("lat"), table.column("lon"), lon_range="0..360", invalid_lat=lat_policy,
            _names=("column 'lat'", "column 'lon'"),
        )
        self._apply_locations(_combine(lat), _combine(lon), options)
        self._locations = table
        self._location_zones = zones
        if correction is not None and correction is not model_height:
            explicit = source is not None
            try:
                if source is None:
                    source = self._height_source()
                predicates = source._predicates if explicit else ()
                if source is not self:
                    source.with_locations(
                        table, max_distance=max_distance, neighbours=neighbours, interpolate=interpolate, invalid_lat=invalid_lat
                    )
                with contextlib.nullcontext() if explicit else source._only_heights():
                    _height_correction.read_grounds(correction, source, predicates, explicit)
            except BaseException:
                self._locations = None  # not a reader which gives uncorrected values
                raise
        self._height = correction
        return self

    def _height_source(self) -> Any:
        """A reader of all the fields of this one's source, for the height of the model; itself if there can be no other."""
        return self

    def _height_fields(self) -> Iterator[_F]:
        """The fields among which the height of the model is looked for: a pass which ignores the predicates."""
        self._pass_generation += 1
        self._start_iteration()
        while True:
            try:
                yield self._next_field()
            except StopIteration:
                return

    def _only_heights(self) -> contextlib.AbstractContextManager[None]:
        """While a reader looks for the height of the model in its own source: for one whose `where` decides what is read."""
        return contextlib.nullcontext()

    def _finish_located(self, table: pa.Table, field: Any, scale: float = 1.0) -> pa.Table:
        """The columns of ``height`` and ``local_time`` for a location result (``field`` None: one with no rows)."""
        if self._height is not None:
            table = self._height.without(table) if field is None else self._height.apply(field, table, scale)
        return self._with_local_time(table)

    def _with_local_time(self, table: pa.Table) -> pa.Table:
        """Appends ``timezone`` and ``local_datetime`` to a location result (no-op unless ``local_time`` was set)."""
        return with_local_time(table, self._location_zones)

    @_recorded
    def with_shapes(
        self: _R,
        shapes: Any,
        label: str | Sequence[str] | None = None,
        properties: Sequence[str] | bool = False,
        if_empty: Literal["nearest", "skip"] = "nearest",
        cells: Literal["centre", "touched", "fraction"] = "centre",
    ) -> _R:
        """
        Selects the grid points inside shapes (polygons) instead of the whole grid.

        Parameters
        ----------
        shapes
            A GeoJSON file / text / dict, a shapefile (``.shp`` or ``.zip``, needs pyshp:
            ``pip install 'gribtoarrow[shapes]'``), a ``{label: geometry}`` mapping, WKT / WKB (needs shapely), an
            object with ``__geo_interface__`` (shapely, GeoPandas) or a list of those. Only Polygon and MultiPolygon
            shapes are accepted, in WGS84 lon / lat (see `gribtoarrow.shapes.read`).
        label : str or sequence of str, optional
            The property holding the label of each shape, or one label per shape. Default: the mapping key, the
            feature ``id``, else the position of the shape.
        properties : bool or sequence of str
            Pass through the properties of the shapes as columns (all of them, or the names given).
        if_empty : {"nearest", "skip"}
            ``"nearest"`` (default): a shape with no grid point gets the grid point nearest to its representative
            point, so every shape appears in the result (a shape outside the grid stays empty). ``"skip"`` drops it.
        cells : {"centre", "touched", "fraction"}
            Which grid cells count as inside a shape. ``"centre"`` (the default): the grid point (the cell centre) is
            inside, and a point on an edge shared by two shapes belongs to exactly one of them. ``"touched"``: the
            cell and the shape overlap with positive area (a border cell belongs to every shape it overlaps).
            ``"fraction"``: as ``"touched"`` plus a ``fraction`` column (float32), the fraction of the cell area inside
            the shape (planar in lon / lat). ``"touched"`` and ``"fraction"`` need a structured grid.

        Returns
        -------
        GribReader
            This reader, so calls can be chained.

        Notes
        -----
        The fields then give one row per (shape, grid point) instead of the whole grid: ``shape_id``, ``shape``,
        ``fraction`` (``cells="fraction"``), the properties, parameterId, modelNo, forecast_date, datetime, latitude,
        longitude and value, ordered by shape and then by grid point. A point inside several shapes appears once
        for each of them. The selection is computed once per grid. Mutually exclusive with `with_locations`; calling
        `with_shapes` again replaces the shapes.
        """
        if self._locations is not None:
            raise ValueError(_SHAPES_AND_LOCATIONS)
        if if_empty not in ("nearest", "skip"):
            raise ValueError("if_empty must be 'nearest' or 'skip'")
        _shapes._check_cells(cells)
        shape_set = _shapes.read(shapes, label=label, properties=properties)
        self._shapes = _ShapeSelection(shape_set, _shape_passthrough(shape_set), if_empty, cells)
        self._apply_shapes(shape_set, if_empty, cells)
        return self

    @_recorded
    def with_h3(
        self: _R,
        cells_or_shapes: Any,
        resolution: int | None = None,
        *,
        method: Literal["nearest", "bilinear", "idw"] = "nearest",
        invalid_lat: _coords.InvalidLocationLat = "drop",
    ) -> _R:
        """
        Reads the fields at the centres of H3 hexagons (see `gribtoarrow.h3`): every dataset read this way is sampled at
        exactly the same cells, so datasets of different grids join cell to cell on the ``h3`` column.

        Parameters
        ----------
        cells_or_shapes
            Either the cells: a ``uint64`` Arrow array (or hexadecimal strings, or a list of either), or a table with an
            ``h3`` column, whose other columns are passed through like those of `with_locations`. Or shapes, anything
            `with_shapes` accepts, which are covered with the cells of ``resolution`` whose centre is inside
            (`gribtoarrow.h3.cells_in_shapes`, which has the other containment modes: pass its result to use them).
        resolution : int, optional
            The H3 resolution (0 to 15) of the cells covering shapes: required for shapes (see
            `gribtoarrow.h3.suggest_h3_resolution` with ``method="sample"``), not allowed for cells.
        method : {"nearest", "bilinear", "idw"}, default "nearest"
            ``"nearest"``: the value of the grid point nearest to the centre. ``"bilinear"``: the bilinear interpolation
            between the corners of the grid cell around the centre (``interpolate="bilinear"`` of `with_locations`:
            regular and reduced lat / lon and Gaussian grids only, null if a corner is masked). ``"idw"``: the inverse
            distance weighted mean of the four nearest grid points (``neighbours=4, interpolate="idw"``), on any grid.
        invalid_lat
            As in `with_locations`; the centres of valid cells are always valid, so this only matters for
            consistency.

        Returns
        -------
        GribReader
            This reader, so calls can be chained. It is `with_locations` of the centres: the ``lat`` / ``lon`` columns
            of the result are the centres, ``h3`` is the cell (``uint64``, a pass through column), and
            ``nearestlatitude`` / ``nearestlongitude`` / ``distance`` say where the value came from. With shapes
            there are also ``shape_id`` and ``shape``. Mutually exclusive with `with_shapes`, and `to_table`'s
            ``h3_resolution=`` can not be added to it (the column exists).
        """
        if method not in ("nearest", "bilinear", "idw"):
            raise ValueError(f"method must be 'nearest', 'bilinear' or 'idw', not {method!r}")
        if resolution is not None:
            resolution = _h3._check_resolution(resolution)
        locations = _h3.location_table(cells_or_shapes, resolution)
        if method == "bilinear":
            return self.with_locations(locations, interpolate="bilinear", invalid_lat=invalid_lat)
        if method == "idw":
            return self.with_locations(locations, neighbours=4, interpolate="idw", invalid_lat=invalid_lat)
        return self.with_locations(locations, invalid_lat=invalid_lat)

    @_recorded
    def with_conversions(self: _R, conversions: TableLike) -> _R:
        """
        Adds conversions which are applied to each message with a matching parameterId.

        Parameters
        ----------
        conversions : str, os.PathLike or Arrow-like
            A path to a csv (with a header row and matching column names), or anything Arrow-like
            (pyarrow Table, polars DataFrame ...) containing the columns parameterId (int) and
            addition_value, subtraction_value, multiplication_value, division_value, ceiling_value
            (int / float).

        Returns
        -------
        GribReader
            This reader, so calls can be chained.

        Notes
        -----
        When the parameterId of a message matches a parameterId in this table the appropriate operation
        is applied. e.g. to convert from Kelvin to Celsius pass a table with the parameterId and 273.15 in
        the column subtraction_value.
        """
        if isinstance(conversions, (str, os.PathLike)):
            table = _read_csv(conversions, _CONVERSION_FIELDS)
        else:
            table = _to_table(conversions)

        _require_columns(table, _CONVERSION_FIELDS, " passed conversions via arrow")
        table = _cast_columns(table, _CONVERSION_FIELDS)

        parameter_ids = table.column("parameterId").to_pylist()
        operands = [(table.column(name).to_pylist(), function) for name, function in _OPERATIONS]
        for i, parameter_id in enumerate(parameter_ids):
            for column, function in operands:
                if column[i] is not None:
                    # the first row for a parameterId wins
                    self._conversions.setdefault(parameter_id, (function, column[i]))
                    break
        return self


    def where(self: _R, **selection: Any) -> _R:
        """
        Restricts the reader to the fields matching every given condition, **before their values are decoded**.

        Parameters
        ----------
        **selection
            ``variable`` (GRIB shortName), ``level``, ``level_type``, ``step``, ``start_step``, ``step_type``,
            ``member``, ``valid_time`` and ``reference_time``, the properties of a field, or the name of any key of the format (e.g. an eccodes key
            such as ``gridType`` or ``paramId``). A value is

            * a scalar: the field must equal it (``None`` matches a field which has no such value);
            * a list, tuple, set or range: the field must equal one of the values;
            * a ``slice(start, stop)``: ``start <= value < stop``; either end may be None. Meant for ``valid_time`` /
              ``reference_time`` (naive datetimes holding UTC; timezone aware ones are converted) and numbers.

        Returns
        -------
        This reader, so calls can be chained. Several conditions, in one call or in several, must all hold.

        Notes
        -----
        Only the metadata of the fields are read to decide, so a field which is excluded costs no decoding. The
        filter applies to iteration, `map`, `to_table` and `to_parquet` alike (``message_id`` remains the
        position of the message in the file). Like the ``with_*`` methods this configures the reader: call it
        before iterating.
        """
        for name, wanted in selection.items():
            self._predicates.append(_predicate(self, name, wanted))
            self._where_names.append(name)
        return self

    def __iter__(self) -> _ReaderPass[_F]:
        """A new pass over the fields, from the first one.

        Every ``iter(reader)`` (a ``for`` loop, ``list(reader)``, ``to_table`` ...) rewinds the reader and starts a
        new pass, which is its own iterator: ``it = iter(reader); next(it); for f in it`` carries on after the first
        field. A pass started before a later one is abandoned: advancing it raises RuntimeError.
        """
        self._pass_generation += 1
        self._start_iteration()
        return _ReaderPass(self, self._pass_generation, self._prepare_derived())

    def __next__(self) -> _F:
        """Deprecated: ``next(reader)`` continues the reader's current pass, or starts one.

        Use ``next(iter(reader))``, or keep the pass: ``it = iter(reader)`` then ``next(it)``.
        """
        warnings.warn(
            "next(reader) is deprecated: iterate a pass of the reader instead, it = iter(reader); next(it)",
            DeprecationWarning,
            stacklevel=2,
        )
        current = self._current_pass
        if current is None or current.generation != self._pass_generation:
            current = self._current_pass = self.__iter__()
        try:
            return next(current)
        except StopIteration:
            self._current_pass = None  # the pass refers to this reader: don't keep a cycle
            raise

    def map(
        self,
        func: Callable[[_F], _T],
        *,
        max_workers: int | None = None,
        ordered: bool = True,
        prefetch: int | None = None,
    ) -> Iterator[_T]:
        """
        Applies ``func`` to every message in a pool of threads and yields the results.

        The messages are read sequentially in the calling thread (as by iterating the reader) while ``func(message)``
        runs in a `concurrent.futures.ThreadPoolExecutor`. Decoding releases the GIL, so
        ``reader.map(lambda m: m.get_data())`` scales with the number of cores.

        Parameters
        ----------
        func : callable
            Called with each `GribMessage`, in a worker thread. It must not iterate this reader.
        max_workers : int, optional
            Number of threads. Defaults to the ``max_workers`` setting (see `gribtoarrow.set_defaults`), else the number
            of CPUs, at most 32.
        ordered : bool, default True
            Yield the results in file order. If False they are yielded as they complete.
        prefetch : int, optional
            Maximum number of messages being processed (or waiting to be consumed) at any time, which bounds the
            memory used. Defaults to the ``prefetch`` setting, else 2 * ``max_workers``.

        Returns
        -------
        Iterator
            The results of ``func``. If ``func`` (or reading the file) raises, the exception is raised from the
            iterator after the work not started yet is cancelled. Closing or dropping the iterator early cancels
            the remaining work and waits for the messages in progress.

        Notes
        -----
        Arguments are validated immediately, the file is read when the iterator is first advanced.
        Only one `map` / iteration of a reader may run at a time.
        """
        if max_workers is not None and max_workers < 1:
            raise ValueError("max_workers must be at least 1")
        if prefetch is not None and prefetch < 1:
            raise ValueError("prefetch must be at least 1")
        workers = _settings.resolve("max_workers", max_workers, self)
        if workers is None:
            workers = _default_workers()
        window = _settings.resolve("prefetch", prefetch, self)
        if window is None:
            window = 2 * workers
        return self._map(func, workers, ordered, window)

    def _map(self, func: Callable[[_F], _T], workers: int, ordered: bool, window: int) -> Iterator[_T]:
        executor = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="gribtoarrow")
        pending: deque[Future[_T]] = deque()
        try:
            messages = iter(self)
            exhausted = False
            while True:
                while not exhausted and len(pending) < window:
                    try:
                        message = next(messages)
                    except StopIteration:
                        exhausted = True
                        break
                    # the workers run in a copy of this thread's context: they see its `settings(...)` block
                    pending.append(executor.submit(contextvars.copy_context().run, func, message))
                if not pending:
                    return
                if ordered:
                    future = pending.popleft()
                else:
                    done, _ = wait(pending, return_when=FIRST_COMPLETED)
                    future = next(iter(done))
                    pending.remove(future)
                yield future.result()
        finally:
            # runs on an exception, on close() and when the generator is garbage collected
            for future in pending:
                future.cancel()
            executor.shutdown(wait=True, cancel_futures=True)

    def _geometry_table(
        self,
        table: pa.Table,
        geometry: _geometry.Encoding | None,
        point: _geometry.Point = "location",
        message: Any = None,
    ) -> pa.Table:
        if geometry is None:
            return table
        if message is not None and _geometry._is_polygon(geometry):
            return _cell_table(self, table, geometry, message)
        return _geometry._for_reader(table, geometry, point)

    def _auto_h3_resolution(self, field: Any) -> int:
        """The resolution ``h3_resolution="auto"`` gives to the grid of ``field`` (``suggest_h3_resolution(method="bin")``),
        worked out once per grid."""
        grid: str = field.grid_id
        with self._h3_lock:
            known = self._h3_auto.get(grid) if grid else None
        if known is None:
            known = _h3.suggest_h3_resolution(field, method="bin")
            if grid:
                with self._h3_lock:
                    self._h3_auto[grid] = known
        return known

    def _h3_table(
        self,
        table: pa.Table,
        h3_resolution: _h3.H3Resolution | None,
        point: _geometry.Point = "location",
        field: Any = None,
    ) -> pa.Table:
        if h3_resolution is None:
            return table
        return _h3.for_reader(self, table, h3_resolution, field, point)

    #: the columns of a whole grid `_field_table` that the conservative table replaces
    _GRID_COLUMNS = ("Latitudes", "Longitudes", "FileLongitudes", "Values")

    def _check_conservative(
        self,
        h3_resolution: _h3.H3Resolution | None,
        with_locations: bool | None,
        geometry: _geometry.Encoding | None,
    ) -> None:
        """The restrictions of ``h3_method="conservative"``."""
        if h3_resolution is None:
            raise ValueError("h3_method='conservative' needs h3_resolution (an integer from 0 to 15, or 'auto')")
        if self._selects_points() or with_locations:
            raise ValueError(
                "h3_method='conservative' remaps whole grids: it can not be combined with with_locations, "
                "with_shapes or with_h3 (their rows are points, not cells)"
            )
        if geometry is not None:
            raise ValueError(
                "h3_method='conservative' gives one row per hexagon, not per grid point: it can not be combined "
                "with geometry="
            )

    def _h3_weights(self, field: Any, resolution: int) -> Any:
        """The overlap weights of the grid of ``field`` at ``resolution`` (`gribtoarrow.h3.conservative_weights`),
        built once per grid: the last two are kept (a global 0.25 degree grid at resolution 5 is about 100 MB)."""
        grid = field.grid_id
        key = (grid, resolution)
        with self._h3_weights_lock:
            known = self._h3_weights_cache.pop(key, None) if grid else None
            if known is None:
                known = _h3._build_weights(field, resolution)
            if grid:
                self._h3_weights_cache[key] = known  # most recent last
                while len(self._h3_weights_cache) > 2:
                    del self._h3_weights_cache[next(iter(self._h3_weights_cache))]
        return known

    def _conservative_table(
        self, field: Any, h3_resolution: _h3.H3Resolution, namer: _variables.Namer | None = None
    ) -> pa.Table:
        """The rows of ``to_table(h3_method="conservative")`` for a field (legacy names, longitudes as stored): the
        identifying columns of the field repeated for every hexagon, then Latitudes, Longitudes, Values, coverage, h3."""
        resolution = self._auto_h3_resolution(field) if h3_resolution == "auto" else h3_resolution
        weights = _h3._weights_of(field, resolution)
        table = self._field_table(field, False, namer=namer)
        values = pc.cast(_combine(table.column("Values")), pa.float64())
        hexagons = pa.table(weights.apply(values))
        identity = [c for c in table.column_names if c not in self._GRID_COLUMNS]
        repeated = table.select(identity).take(pa.repeat(pa.scalar(0, pa.int64()), hexagons.num_rows))
        names = {"latitude": "Latitudes", "longitude": "Longitudes", "value": "Values"}
        centres = hexagons.column("longitude")
        if (_h3.pc.max(table.column("Longitudes")).as_py() or 0.0) > 180.0:
            # the file stores longitudes in 0..360: the centres are given as the grid points are (longitudes="file")
            centres = _h3.pc.if_else(_h3.pc.less(centres, 0.0), _h3.pc.add(centres, 360.0), centres)
        columns = [(names[c], hexagons.column(c)) for c in ("latitude", "longitude", "value")]
        columns[1] = ("Longitudes", centres)
        columns += [("coverage", hexagons.column("coverage")), ("h3", hexagons.column("h3"))]
        for name, column in columns:
            repeated = repeated.append_column(name, column)
        return repeated

    def _empty_conservative_table(self) -> pa.Table:
        """`_conservative_table` with no rows, for a reader which matched no field."""
        table = self._empty_grid_table()
        table = table.append_column("coverage", pa.chunked_array([], type=pa.float64()))
        return table.append_column("h3", pa.chunked_array([], type=pa.uint64()))

    def to_table(
        self,
        max_workers: int | None = None,
        *,
        with_locations: bool | None = None,
        geometry: _geometry.Encoding | None = None,
        geometry_point: _geometry.Point = "location",
        h3_resolution: _h3.H3Resolution | None = None,
        h3_method: _h3.H3Method = "point",
        names: ColumnNames | None = None,
        longitudes: Longitudes | None = None,
        missing: Missing | None = None,
        identity_columns: bool = False,
        variable_names: VariableNames | None = None,
    ) -> pa.Table:
        """
        Reads every message (in parallel) into one table, in file order.

        Parameters
        ----------
        max_workers : int, optional
            Number of decoding threads, see `map` (the ``max_workers`` setting, else the number of CPUs, at most 32).
        with_locations : bool, optional
            Use `GribMessage.get_data_with_locations` instead of `GribMessage.get_data`. Defaults to True if
            locations were set on the reader.
        geometry : {"point", "wkb", "polygon", "polygon_wkb"}, optional
            Append a ``geometry`` column and GeoParquet metadata, see `gribtoarrow.geometry`: ``"point"`` is GeoArrow
            ``geoarrow.point`` (for lonboard, GeoPandas, DuckDB, polars), ``"wkb"`` is ``geoarrow.wkb`` (GeoParquet 1.0,
            for files every GIS reads). Longitudes are wrapped into [-180, 180). ``"polygon"`` and ``"polygon_wkb"`` are
            the same two encodings for the grid *cell* of every row (the bounds of ``cells="touched"``: midpoints
            between neighbouring points, latitudes clamped to +-90; skewed quadrilaterals on projected grids) instead of
            its point. They need whole grids with a 2-D layout (not reduced / unstructured grids, and not combined with
            ``with_locations`` / ``with_shapes``), else ValueError. A cell on the antimeridian reaches past +-180
            instead of being split.
        geometry_point : {"location", "grid"}, default "location"
            With locations, the point of each row: ``"location"`` the location itself (``lat`` / ``lon``, e.g. the
            station), ``"grid"`` the grid point its value came from (``nearestlatitude`` / ``nearestlongitude``,
            null where none was within ``max_distance``). Without locations every row is a grid point and this has
            no effect.
        h3_resolution : int or "auto", optional
            Append a ``h3`` column (``uint64``, last): the H3 hexagon (see `gribtoarrow.h3`) of every row, at this
            resolution (0 to 15). The row is the grid point, or with locations the location itself (a latitude outside
            [-90, 90] gives a null cell). Several grid points share a hexagon: aggregate with ``GROUP BY h3``.
            ``"auto"`` picks `gribtoarrow.h3.suggest_h3_resolution` (``method="bin"``) for the grid of each message, so
            a file with several grids can hold cells of different resolutions in one column: compare or join
            data of different resolutions only after ``h3_cell_to_parent`` to the coarser one. In the table the
            ``h3`` column comes after the ``geometry`` column, if any.
        h3_method : {"point", "conservative"}, default "point"
            ``"point"`` is the ``h3_resolution`` above: a row per grid point. ``"conservative"`` remaps every message
            to the hexagons by area: one row per hexagon that overlaps the grid, with the identifying columns of the
            message, then ``Latitudes`` / ``Longitudes`` (the centre of the hexagon), ``Values`` (the mean of the cells
            overlapping it, weighted by the area of the overlap, over the cells with a value; null where there is
            none), ``coverage`` (the area of those cells inside the hexagon divided by its area: 1 inside the grid,
            less at the edge of a regional grid and where values are missing) and ``h3``, sorted by ``h3`` within a
            message. ``Values * coverage * area`` summed over the hexagons is the sum of ``value * area`` over the
            cells: use it for quantities that are summed (precipitation, fluxes). It needs ``h3_resolution`` and a
            structured grid (a 2-D layout, as for ``geometry="polygon"``), and can not be combined with
            ``with_locations``, ``with_shapes``, ``with_h3`` or ``geometry``: ValueError. See
            `gribtoarrow.h3.remap_conservative`.
        names : {"legacy", "v1"}, optional
            The column names, see `gribtoarrow.set_column_names`; defaults to that setting. ``"v1"`` names the
            coordinates and the value ``latitude`` / ``longitude`` / ``value`` on every path (the grid point the
            value came from).
        longitudes : {"normalised", "file", "both"}, optional
            The longitude of the grid point: in [-180, 180) (``"normalised"``), as the file stores it (``"file"``), or
            normalised plus the file's in an extra column (``"both"``); see `gribtoarrow.set_longitudes`, whose setting
            is the default.
        missing : {"null", "file"} or float, optional
            What a point missing under a GRIB bitmap holds in the value column: null (``"null"``, the default; no extra
            work), the field's own marker (``"file"``: the message's ``missingValue``, the Zarr variable's
            ``_FillValue`` / ``missing_value`` or null without one, null for a `TableReader`) or the number given; see
            `gribtoarrow.get_defaults` for where the default comes from. Rows of locations or shapes without a grid
            point (``max_distance``) stay null.
        identity_columns : bool, default False
            Add the ``forecast_date`` (``timestamp[us]``) and ``modelNo`` (``uint8``) columns, after ``datetime``: the
            run and the member of the message, as the location and shape results give them (which have them already:
            nothing changes there). Null where the reader does not know them. A table with them keeps runs and members
            apart in a database, where the metadata of a Parquet file does not go; `TableReader` reads them back.
            Off by default: the default schema does not change.
        variable_names : {"off", "eccodes", "noaa", "canonical"} or mapping, optional
            Add two columns after ``shortName``: ``variable``, the name of the variable in one convention whatever the
            source, and ``units``. ``"canonical"`` has readable names, those of ERA5 where there is one
            (``2m_temperature``, ``total_precipitation``); ``"noaa"`` the NCEP abbreviations, without the height
            (``TMP``, ``APCP``); ``"eccodes"`` the shortNames (``2t``, ``tp``), for Zarr too. A mapping gives your own names
            by ``paramId`` or ``shortName`` (``{228: "rain", "2t": "temperature"}``; the ``paramId`` wins). A variable
            without a name there keeps its ``shortName``, with one warning which lists them (none for a mapping).
            ``shortName`` itself is unchanged, and **no value is converted**: ``total_precipitation`` is in ``m`` from
            ECMWF and in ``kg m**-2`` from NCEP, as ``units`` says. ``units`` is null if it is unknown, or if
            `with_conversions` changed the values. Defaults to the ``variable_names`` setting (``"off"``).

        Returns
        -------
        pyarrow.Table
            The rows of `GribMessage.get_data` (value, latitude, longitude) or `GribMessage.get_data_with_locations`
            of every message, preceded by the columns that identify the message: ``message_id``, ``shortName``,
            ``parameterId``, ``step``, ``level``, ``typeOfLevel`` and ``datetime`` (the valid time). With locations,
            ``parameterId`` and ``datetime`` come from the location columns and ``message_id`` etc. are added first.
            ``shortName`` and ``typeOfLevel`` are dictionary encoded.

        Notes
        -----
        The whole result is held in memory: a file with many large messages needs a lot of it.
        Use `map` to process the messages one at a time instead.
        """
        namer = _variables.resolve(variable_names, self)
        self._plan_terminal("to_table", {"variable_names": namer is not None})
        if geometry is not None:
            _geometry._check_encoding(geometry, polygons=self._cell_polygons)
        _geometry._check_point(geometry_point)
        h3_resolution = _h3._check_reader_resolution(h3_resolution)
        conservative = _h3._check_method(h3_method) == "conservative"
        if conservative:
            self._check_conservative(h3_resolution, with_locations, geometry)
        names = _names.resolve(names, self)
        lons = _longitudes.resolve(longitudes, self)
        miss = _missing.resolve(missing, self)
        use_locations = self._selects_points() if with_locations is None else with_locations

        if conservative:
            assert h3_resolution is not None
            resolution = h3_resolution
            conserved = list(
                self.map(lambda m: self._conservative_table(m, resolution, namer), max_workers=max_workers)
            )
            if namer is not None:
                namer.warn()
            if not conserved:
                empty = self._empty_conservative_table()
                if namer is not None:
                    empty = _variables.add_columns(empty, "", "")
                return _names.apply(empty, names, lons)
            return _names.apply(pa.concat_tables(conserved), names, lons)

        def build(message: _F) -> pa.Table:
            table = self._geometry_table(
                self._field_table(message, use_locations, miss, identity_columns=identity_columns, namer=namer),
                geometry,
                geometry_point,
                message,
            )
            return self._h3_table(table, h3_resolution, field=message)

        tables = list(self.map(build, max_workers=max_workers))
        if namer is not None:
            namer.warn()
        if not tables:
            empty = self._empty_table(use_locations)
            if identity_columns:
                empty = self._with_identity_columns(empty)
            if namer is not None:
                empty = _variables.add_columns(empty, "", "")
            empty = self._geometry_table(empty, geometry, geometry_point)
            return _names.apply(self._h3_table(empty, h3_resolution), names, lons)
        return _names.apply(pa.concat_tables(tables), names, lons)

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
        geometry: _geometry.Encoding | None = None,
        geometry_point: _geometry.Point = "location",
        h3_resolution: _h3.H3Resolution | None = None,
        h3_method: _h3.H3Method = "point",
        names: ColumnNames | None = None,
        longitudes: Longitudes | None = None,
        missing: Missing | None = None,
        identity_columns: bool = False,
        variable_names: VariableNames | None = None,
    ) -> ParquetResult:
        """
        Writes every message to a Parquet dataset, decoding *and* writing in parallel.

        A single ``pyarrow.parquet.ParquetWriter`` is serial, so after `map` made decoding fast the Parquet write
        becomes the bottleneck. Here every worker thread encodes the row groups of its messages (one per message) and
        appends them to its own file or, with ``single_file=True``, hands them to the one that writes the file, so
        the whole export scales with ``max_workers``.
        Only about ``prefetch`` messages are in memory at a time.

        Parameters
        ----------
        path : str or os.PathLike
            The dataset directory (the default) or, with ``single_file=True``, the file to write.
        max_workers : int, optional
            Number of threads, see `map` (the ``max_workers`` setting, else the number of CPUs, at most 32).
        partition_by : sequence of str, optional
            GRIB keys (as read by `GribMessage.try_get_key`, e.g. ``["shortName", "typeOfLevel"]``) to partition
            by, hive style: ``shortName=t/typeOfLevel=surface/part-00000003.parquet``. One file per message.
            The key columns are also kept inside the files, so that reading the files alone (without hive
            partitioning) gives the same table as `to_table`. A message without the key raises ``ValueError``.
        layout : {"long", "normalized"}, default "long"
            ``"long"`` writes the columns of `to_table`. ``"normalized"`` writes two tables under ``path``:
            ``grid/`` (``grid_id`` int64, ``point`` uint32, ``Latitudes``, ``Longitudes``), written once per
            distinct grid, and ``values/`` (the identifying columns of `to_table`, then ``grid_id``, ``point`` and
            ``Values``), plus ``grids/``, one small file with a row per grid (``grid_id``, ``key``, ``gridType``, ``Ni``,
            ``Nj``, ``radius_km``: the ``grids=`` of `TableReader`). Join them on ``grid_id`` and ``point`` to get the long table. It cannot be combined with
            locations.
        with_locations : bool, optional
            As in `to_table`: write `GribMessage.get_data_with_locations`. Defaults to True if locations were set.
        single_file : bool, default False
            Write one Parquet file at ``path``, in file order, instead of a directory. Decoding and
            encoding are parallel, only appending the bytes is not. Not with ``partition_by`` or ``layout="normalized"``.
        existing : {"error", "overwrite"}, default "error"
            What to do if ``path`` exists: raise `FileExistsError` or replace it.
        compression : str, default "zstd"
            Any Parquet codec of pyarrow: "zstd", "snappy", "lz4", "gzip", "brotli" or "none".
        compression_level : int, optional
            The codec's level (pyarrow's default if None).
        byte_stream_split : bool, default False
            Encode the floating point columns with BYTE_STREAM_SPLIT instead of the dictionary / plain encoding.
            This can make noisy float data smaller and faster to compress, but on smooth or repetitive data
            (regular grids) the dictionary wins: measure on your data.
        float32 : bool, default False
            Lossy: write ``Values`` (``value`` with locations) as float32, which halves that column.
        row_group_size : int, optional
            Maximum rows per row group. By default every message is one row group.
        max_rows_per_file : int, optional
            Start a new file in a thread once it holds this many rows (checked between messages, so a file can
            exceed it by up to one message). Not used for ``partition_by`` or ``single_file``.
        prefetch : int, optional
            Passed to `map`: messages in flight at a time (the ``prefetch`` setting, else 2 * ``max_workers``).
        geometry : {"point", "wkb", "polygon", "polygon_wkb"}, optional
            Write GeoParquet: a ``geometry`` column of points or, with ``"polygon"`` / ``"polygon_wkb"``, of grid cells
            (as in `to_table`) and the ``geo`` file metadata, so
            QGIS / GDAL, DuckDB spatial, GeoPandas and BigQuery open the files as geometry. ``"wkb"`` gives
            GeoParquet 1.0, which every reader supports; ``"point"`` gives GeoParquet 1.1's native encoding,
            smaller and faster but newer. With ``layout="normalized"`` the geometry goes in the ``grid/`` table.
        geometry_point : {"location", "grid"}, default "location"
            As in `to_table`: with locations, the location itself or the grid point its value came from.
        h3_resolution : int or "auto", optional
            As in `to_table`: a ``h3`` column (``uint64``) with the H3 hexagon of every row. With
            ``layout="normalized"`` it goes in the ``grid/`` table, next to the geometry.
        h3_method : {"point", "conservative"}, default "point"
            As in `to_table`: ``"conservative"`` writes one row per hexagon and message, the area-weighted remapping
            of the grid cells (with a ``coverage`` column). Not with ``layout="normalized"``, locations, shapes or
            ``geometry``.
        names : {"legacy", "v1"}, optional
            As in `to_table`. The ``grid/`` and ``values/`` tables of ``layout="normalized"`` use the same names.
        longitudes : {"normalised", "file", "both"}, optional
            As in `to_table`. In ``layout="normalized"`` the longitudes are in the ``grid/`` table.
        missing : {"null", "file"} or float, optional
            As in `to_table`.
        identity_columns : bool, default False
            As in `to_table`: write ``forecast_date`` and ``modelNo`` as columns (in ``values/`` of the normalized
            layout), so that the run and the member survive a query in DuckDB, polars or a database, and can be
            used in ``partition_by``. The ``gribtoarrow:messages`` metadata then does not repeat them.
        variable_names : {"off", "eccodes", "noaa", "canonical"} or mapping, optional
            As in `to_table` (the columns are in ``values/`` of the normalized layout). ``partition_by=["variable"]`` then
            partitions by these names.

        Returns
        -------
        ParquetResult
            ``path``, the ``files`` written (not the ``grids/`` table of the normalized layout), the number of ``rows``
            and ``messages``.

        Raises
        ------
        FileExistsError
            ``path`` exists and ``existing="error"``.
        ValueError
            Invalid options, or a ``partition_by`` key that a message does not have.

        Notes
        -----
        The output is written to a temporary sibling of ``path`` (``.<name>.tmp-<id>``) which is renamed to
        ``path`` only after everything was written, and removed if anything fails. A crashed process (kill, power
        loss) can leave the temporary directory behind but never a half written ``path``. With
        ``existing="overwrite"`` the old data is moved aside during the swap and put back if the swap fails.

        The order of rows in a dataset is not deterministic with more than one worker. To get the order of
        `to_table` sort by ``message_id`` (and, in the normalized layout, ``point``)::

            pq.read_table(path).sort_by("message_id")

        The files of a dataset are readable by ``pyarrow.parquet.read_table`` / ``pyarrow.dataset``, polars
        (``pl.scan_parquet(path + "/**/*.parquet", hive_partitioning=False)``), duckdb and so on.
        An empty file produces an empty directory (or, with ``single_file``, an empty table).
        """
        from ._parquet import to_parquet

        namer = _variables.resolve(variable_names, self)
        self._plan_terminal("to_parquet", {"partition_by": partition_by, "variable_names": namer is not None})
        result = to_parquet(
            self,
            path,
            max_workers=max_workers,
            partition_by=partition_by,
            layout=layout,
            with_locations=with_locations,
            single_file=single_file,
            existing=existing,
            compression=compression,
            compression_level=compression_level,
            byte_stream_split=byte_stream_split,
            float32=float32,
            row_group_size=row_group_size,
            max_rows_per_file=max_rows_per_file,
            prefetch=prefetch,
            geometry=geometry,
            geometry_point=geometry_point,
            h3_resolution=h3_resolution,
            h3_method=h3_method,
            names=_names.resolve(names, self),
            longitudes=_longitudes.resolve(longitudes, self),
            missing=_missing.resolve(missing, self),
            identity_columns=identity_columns,
            namer=namer,
        )
        if namer is not None:
            namer.warn()
        return result

    withLocations = with_locations
    withShapes = with_shapes
    withConversions = with_conversions


class GribReader(_BaseReader[GribMessage]):
    """
    Enables the easy conversion of data in the grib format to Apache Arrow.

    The main entry point is a class called GribReader. Iterate over it to get `GribMessage` objects.
    The ``with_*`` methods configure the reader and return it, so they can be chained.

    Thread safety: iterating the reader (``next()``) reads the file sequentially and is not parallel, but the
    messages it returns are independent: several threads may call `GribMessage.get_data` /
    `GribMessage.get_data_with_locations` on messages of the same reader at once, sharing one nearest point cache.
    `map` and `to_table` do this for you. Configure the reader (``with_*``) before starting to decode.

    The old camelCase names (``withLocations`` ...) are kept as aliases of the snake_case methods.
    """

    _cell_polygons = True

    def __init__(
        self,
        filepath: str | os.PathLike[str] | Iterable[str | os.PathLike[str] | bytes | bytearray | memoryview],
        *,
        longitudes: Longitudes | None = None,
        names: ColumnNames | None = None,
        missing: Missing | None = None,
        variable_names: VariableNames | None = None,
    ) -> None:
        """
        Creates a new Grib reader.

        Parameters
        ----------
        filepath : str or os.PathLike, or several
            The path of the GRIB file. For several files a list, whose items may also be GRIB in memory, or a pattern
            such as ``"gfs.t00z.pgrb2.0p25.f*"`` (``**`` matches directories; the files are read in the order of their
            names, without ``.idx`` and ``.index`` files). The reader gives what it would for one file with all the
            messages: ``message_id`` runs on from file to file.
        longitudes : {"normalised", "file", "both"}, optional
            The longitudes of everything this reader and its messages produce, unless a call says otherwise; by
            default the ``with gribtoarrow.settings(...)`` / `gribtoarrow.set_defaults` / environment value
            (see `gribtoarrow.get_defaults`).
        names : {"legacy", "v1"}, optional
            The column names, as ``longitudes``.
        missing : {"null", "file"} or float, optional
            What a point missing under a GRIB bitmap holds in the tables of this reader (see `gribtoarrow.get_defaults`
            for the default): null, the field's own marker (``"file"``) or a number, as ``longitudes``.
        variable_names : {"off", "eccodes", "noaa", "canonical"} or mapping, optional
            Add the ``variable`` and ``units`` columns to the tables of this reader (see `to_table`), as ``longitudes``.
        """
        if _sources.is_several(filepath):
            self._read_several(_sources.expand_all(filepath))
        else:
            self._core = _core.GribReader(os.fspath(cast("str | os.PathLike[str]", filepath)))
        self._init_state(longitudes, names, missing, variable_names)

    def _read_several(self, items: list[Any]) -> None:
        # this core is over no data and never read: it holds the configuration and the caches which the files share
        core = self._core = _core.GribReader(memoryview(b"GRIB"))
        self._files = _sources.Files(items, lambda opened: opened.configureLike(core))

    #: the files of a reader of several, whose own `_core` reads nothing
    _files: _sources.Files | None = None
    _walking: Iterator[tuple[tuple[int, int], _core.GribMessage]] | None = None

    def _walk(self) -> Iterator[tuple[Any, GribMessage]]:
        """Every message and its place, for `_message_at`. An iteration in progress is not disturbed."""
        found = _sources.messages(self._core) if self._files is None else self._files.walk()
        for place, message in found:
            yield place, GribMessage(message, self)

    def _message_at(self, place: Any, message_id: int) -> GribMessage | None:
        source = self._core.messageAt if self._files is None else self._files.message_at
        message = source(place, message_id)
        return None if message is None else GribMessage(message, self)

    def _file_paths(self) -> list[str]:
        """The files this reader reads."""
        if self._files is not None:
            return self._files.paths()
        path = self._file_path()
        return [] if path is None else [path]

    def _configuration_changed(self) -> None:
        # new ones, not emptied ones: other readers may share them (`_open_like`)
        self._passthrough = {}
        self._nearest_longitudes = {}
        if self._files is not None:
            self._files.reconfigure()

    def _init_state(
        self,
        longitudes: Longitudes | None = None,
        names: ColumnNames | None = None,
        missing: Missing | None = None,
        variable_names: VariableNames | None = None,
    ) -> None:
        super()._init_state(longitudes, names, missing, variable_names)
        # id of a cached nearest point lookup (from the core) -> pass through location columns
        self._passthrough: dict[int, pa.Table] = {}
        # the same id -> the longitudes of its nearest points, which its messages share
        self._nearest_longitudes: dict[int, _longitudes.SharedLongitudes] = {}
        # from_url: the remote file and its index, where with_derived looks for the fields it lacks
        self._remote: tuple[Any, ...] = ()

    def _start_iteration(self) -> None:
        if self._files is not None:
            self._walking = self._files.walk()
            return
        self._core.startIteration()
        self._iterating = True

    def _next_field(self) -> GribMessage:
        if self._walking is not None:
            return GribMessage(next(self._walking)[1], self)
        message = self._core.next()
        if message is None:
            self._iterating = False
            raise StopIteration
        return GribMessage(message, self)

    # the summary

    _iterating = False

    def _source_name(self) -> str:
        if self._files is not None:
            return f"GribReader({len(self._files.items)} files)"
        path = self._core.getFilePath()
        return f"GribReader({path!r})" if path and path != "<memory>" else "GribReader(<memory>)"

    def _file_path(self) -> str | None:
        path = self._core.getFilePath()
        return path if path and path != "<memory>" and os.path.isfile(path) else None

    def _open_like(self, source: str | bytes | bytearray | memoryview) -> GribReader:
        """A reader of another file (or GRIB in memory) with the configuration of this one. They share the nearest
        points and the geometry of their grids, which are computed once for all."""
        other = GribReader(source) if isinstance(source, str) else GribReader.from_bytes(source)
        other._core.configureLike(self._core)
        for name in ("_locations", "_shapes", "_location_options", "_location_zones", "_height", "_passthrough", "_nearest_longitudes"):
            setattr(other, name, getattr(self, name))
        other._own_settings = dict(self._own_settings)
        other._conversions = dict(self._conversions)
        other._predicates = list(self._predicates)
        other._where_names = list(self._where_names)
        other._replay = list(self._replay)
        return other

    def _height_source(self) -> GribReader:
        path = self._file_path() if self._files is None else None
        return self if path is None else GribReader(path)

    def _cheap_to_scan(self) -> bool:
        return self._file_path() is not None

    def _enumerate_for_summary(self) -> Iterator[GribMessage]:
        if self._files is not None:
            yield from (message for _, message in self._walk())
            return
        path = self._file_path()
        if path is not None:
            # a second reader of the file: this one's iteration (a partial one, or a consumed one) is not touched
            yield from GribReader(path)
            return
        if self._iterating:
            raise RuntimeError("summary() of a reader over memory cannot run while it is being iterated")
        # a reader over memory has no second handle: the scan is a pass of this one, which rewinds it (a pass
        # started before it is abandoned)
        self._pass_generation += 1
        self._start_iteration()
        while True:
            try:
                yield self._next_field()
            except StopIteration:
                return

    def _format_field_table(self, field: GribMessage, with_locations: bool, missing: Missing = "null") -> pa.Table:
        return _message_table(field, with_locations, missing)

    def _empty_grid_table(self) -> pa.Table:
        # the same columns as a result with fields: the identity, then the grid's Latitudes, Longitudes and Values
        columns: dict[str, pa.Array] = {name: pa.array([], type) for name, type in _ID_FIELDS.items()}
        for name in ("Latitudes", "Longitudes", "Values"):
            columns[name] = pa.array([], pa.float64())
        return pa.table(columns)

    def _apply_locations(self, lat: pa.Array, lon: pa.Array, options: LocationOptions) -> None:
        self._core.setLocations(lat, lon)
        self._core.setLocationOptions(options.valid, options.max_distance, options.neighbours, options.idw, options.bilinear)
        self._configuration_changed()

    def _apply_shapes(self, shape_set: _shapes.ShapeSet, if_empty: str, cells: str) -> None:
        lats, lons = _shapes.representative_points(shape_set)
        self._core.setShapes(
            _shapes._polygon_set(shape_set),
            if_empty == "nearest",
            _cells_code(cells),
            pa.array(lats, pa.float64()),
            pa.array(lons, pa.float64()),
        )
        self._configuration_changed()

    def _raw_key(self, field: GribMessage, name: str) -> Any:
        return field.try_get_key(name)

    def _field_id(self, field: GribMessage) -> int:
        return field.get_grib_message_id()

    def _export_grid(self, field: GribMessage) -> dict[str, Any] | None:
        if not isinstance(field, GribMessage):  # a derived field
            return None
        return _grib_grid_info(field)

    def _export_message(self, field: GribMessage) -> dict[str, Any]:
        if not isinstance(field, GribMessage):
            return {}
        return {"forecast_date": field.get_chrono_date(), "modelNo": field.get_perturbation_number()}

    @classmethod
    def from_bytes(
        cls,
        data: bytes | bytearray | memoryview | Any,
        *,
        longitudes: Longitudes | None = None,
        names: ColumnNames | None = None,
        missing: Missing | None = None,
        variable_names: VariableNames | None = None,
    ) -> GribReader:
        """
        Creates a reader over GRIB data held in memory.

        Parameters
        ----------
        data : bytes, bytearray, memoryview or any object supporting the buffer protocol
            One or several concatenated GRIB messages, GRIB1 and / or GRIB2.
        longitudes : {"normalised", "file", "both"}, optional
            The longitudes of everything this reader and its messages produce, unless a call says otherwise; by
            default the ``with gribtoarrow.settings(...)`` / `gribtoarrow.set_defaults` / environment value
            (see `gribtoarrow.get_defaults`).
        names : {"legacy", "v1"}, optional
            The column names, as ``longitudes``.
        missing : {"null", "file"} or float, optional
            What a point missing under a GRIB bitmap holds in the tables of this reader (see `gribtoarrow.get_defaults`
            for the default): null, the field's own marker (``"file"``) or a number, as ``longitudes``.
        variable_names : {"off", "eccodes", "noaa", "canonical"} or mapping, optional
            Add the ``variable`` and ``units`` columns to the tables of this reader (see `to_table`), as ``longitudes``.

        Returns
        -------
        GribReader
            Behaves exactly like a reader of a file: iteration, ``with_locations``, ``with_conversions``
            and the Arrow stream all work, and it can be iterated any number of times.

        Raises
        ------
        GribException
            If ``data`` is empty or holds no GRIB message.

        Notes
        -----
        The bytes are **copied** when the reader is created. The reader and the messages it hands out never refer
        to your buffer, so you can modify, resize or free it straight away. (The copy keeps the lifetime rules
        simple and costs one memcpy, small next to decoding.) On Windows (no ``fmemopen``) the bytes are spooled to an anonymous temporary file instead.
        """
        reader = cls.__new__(cls)
        reader._core = _core.GribReader(memoryview(data))
        reader._init_state(longitudes, names, missing, variable_names)
        return reader

    @classmethod
    def from_ranges(
        cls,
        source: RangeSource,
        ranges: Sequence[ByteRange],
        *,
        max_workers: int = 8,
        timeout: float = 30.0,
        storage_options: dict[str, Any] | None = None,
        longitudes: Longitudes | None = None,
        names: ColumnNames | None = None,
        missing: Missing | None = None,
        variable_names: VariableNames | None = None,
    ) -> GribReader:
        """
        Creates a reader over only the given byte ranges of a (remote) GRIB file.

        Parameters
        ----------
        source : str, os.PathLike or seekable binary file object
            A path, an ``http://`` / ``https://`` URL (the server must support ``Range`` requests), or, when
            ``fsspec`` is installed, any URL it understands (``s3://`` is anonymous by default, ``gs://`` ...).
        ranges : sequence of (offset, length)
            Byte ranges of the file, normally whole GRIB messages. A length of None reads to the end of the file.
            The messages are read in the order given.
        max_workers : int, default 8
            Threads used to fetch ranges concurrently.
        timeout : float, default 30
            Seconds, per HTTP request.
        storage_options : dict, optional
            Passed to ``fsspec`` for non http(s) URLs.
        longitudes : {"normalised", "file", "both"}, optional
            The longitudes of everything this reader and its messages produce, unless a call says otherwise; by
            default the ``with gribtoarrow.settings(...)`` / `gribtoarrow.set_defaults` / environment value
            (see `gribtoarrow.get_defaults`).
        names : {"legacy", "v1"}, optional
            The column names, as ``longitudes``.
        missing : {"null", "file"} or float, optional
            What a point missing under a GRIB bitmap holds in the tables of this reader (see `gribtoarrow.get_defaults`
            for the default): null, the field's own marker (``"file"``) or a number, as ``longitudes``.
        variable_names : {"off", "eccodes", "noaa", "canonical"} or mapping, optional
            Add the ``variable`` and ``units`` columns to the tables of this reader (see `to_table`), as ``longitudes``.

        Returns
        -------
        GribReader
            ``from_bytes`` of the concatenated ranges. Ranges which touch or overlap are fetched with one request.

        Raises
        ------
        RangeRequestError
            If a range can't be fetched (e.g. the server answers 200 instead of 206, or 404).
        """
        data = fetch_ranges(source, ranges, max_workers=max_workers, timeout=timeout, storage_options=storage_options)
        return cls.from_bytes(data, longitudes=longitudes, names=names, missing=missing, variable_names=variable_names)

    @classmethod
    def from_url(
        cls,
        url: str | os.PathLike[str] | Iterable[str | os.PathLike[str]],
        index: str | os.PathLike[str] | pa.Table | None = None,
        where: Where | None = None,
        *,
        max_workers: int = 8,
        timeout: float = 30.0,
        storage_options: dict[str, Any] | None = None,
        longitudes: Longitudes | None = None,
        names: ColumnNames | None = None,
        missing: Missing | None = None,
        variable_names: VariableNames | None = None,
    ) -> GribReader:
        """
        Creates a reader over the messages of a remote GRIB file selected through its index, downloading only those.

        Parameters
        ----------
        url : str or os.PathLike
            The GRIB file: an http(s) URL (e.g. NOAA GFS / HRRR on AWS), a local path, or an fsspec URL. Or several, as
            one reader: those with no message matching ``where`` are left out (a file of step 0 has no precipitation),
            unless that is all of them.
        index : str, os.PathLike or pyarrow.Table, optional
            The index: a URL or path, or a table from `gribtoarrow.index.read_index`. By default ``url + ".idx"``
            (wgrib2 style) and, if that does not exist, ``.index`` in place of the extension (ECMWF open data).
        where : callable, dict or str, optional
            Selects index rows, see `gribtoarrow.index.filter_index`: a callable ``row(dict) -> bool``, a dict of
            column to value or list of values (``{"variable": ["TMP", "UGRD"], "level": "2 m above ground"}``),
            or a regular expression searched in the raw wgrib2 line (``r":TMP:2 m above ground:"``).
            Without it every message is read.
        max_workers : int, default 8
            Threads used to fetch ranges concurrently.
        timeout : float, default 30
            Seconds, per HTTP request.
        storage_options : dict, optional
            Passed to ``fsspec`` for non http(s) URLs.
        longitudes : {"normalised", "file", "both"}, optional
            The longitudes of everything this reader and its messages produce, unless a call says otherwise; by
            default the ``with gribtoarrow.settings(...)`` / `gribtoarrow.set_defaults` / environment value
            (see `gribtoarrow.get_defaults`).
        names : {"legacy", "v1"}, optional
            The column names, as ``longitudes``.
        missing : {"null", "file"} or float, optional
            What a point missing under a GRIB bitmap holds in the tables of this reader (see `gribtoarrow.get_defaults`
            for the default): null, the field's own marker (``"file"``) or a number, as ``longitudes``.
        variable_names : {"off", "eccodes", "noaa", "canonical"} or mapping, optional
            Add the ``variable`` and ``units`` columns to the tables of this reader (see `to_table`), as ``longitudes``.

        Returns
        -------
        GribReader
            Over the selected messages in index order. Adjacent byte ranges are merged into one request.

        Raises
        ------
        ValueError
            If no index row matches ``where``.
        RangeRequestError
            If the index or a byte range can't be fetched.
        """
        from ._derived import RemoteSource

        def fetch(location: str, workers: int) -> tuple[bytes, RemoteSource] | None:
            table: pa.Table
            if isinstance(index, pa.Table):
                table = index
            elif index is not None:
                table = read_index(index, timeout=timeout)
            else:
                table = _find_index(location, timeout)
            rows = select_rows(table, where)
            if not rows:
                return None
            offsets = table.column("offset").to_pylist()
            lengths = table.column("length").to_pylist()
            data = fetch_ranges(
                location,
                [(offsets[i], lengths[i]) for i in rows],
                max_workers=workers,
                timeout=timeout,
                storage_options=storage_options,
            )
            return data, RemoteSource(location, table, tuple(rows), max_workers, timeout, storage_options)

        reader = cls.__new__(cls)
        if isinstance(url, (str, os.PathLike)):
            fetched = [fetch(os.fspath(url), max_workers)]
        else:
            locations = [os.fspath(one) for one in url]
            if not locations:
                raise ValueError("no files to read")
            if index is not None:
                raise ValueError("index= is for one URL: the index of each of several is the file next to it")
            at_once = max(1, min(max_workers, len(locations)))
            with ThreadPoolExecutor(max_workers=at_once) as pool:
                fetched = list(pool.map(lambda location: fetch(location, max(1, max_workers // at_once)), locations))
        found = [one for one in fetched if one is not None]
        if not found:
            raise ValueError("No index row matches the where selection")
        if isinstance(url, (str, os.PathLike)):
            reader._core = _core.GribReader(memoryview(found[0][0]))
        else:
            reader._read_several([data for data, _ in found])
        reader._init_state(longitudes, names, missing, variable_names)
        # with_derived looks in the rest of the index (and the indexes of search= URLs) for the fields it lacks
        reader._remote = tuple(remote for _, remote in found)
        return reader

    @_recorded
    def with_enabled_station_filtering(self, enable_filtering: bool) -> GribReader:
        """
        Enables or disables the filtering of the data by the locations.

        Parameters
        ----------
        enable_filtering : bool
            If True filtering will be done based on the location data and the coordinates of the message.

        Returns
        -------
        GribReader
            This reader, so calls can be chained.
        """
        self._core.withEnabledStationFiltering(bool(enable_filtering))
        self._configuration_changed()
        return self

    def with_repeatable_iterator(self, repeatable: bool = True) -> GribReader:
        """
        Deprecated, does nothing: every reader can be iterated any number of times.

        Parameters
        ----------
        repeatable : bool, default True
            Must be True; False is no longer supported.

        Returns
        -------
        GribReader
            This reader, so calls can be chained.

        Raises
        ------
        ValueError
            If ``repeatable`` is False.
        """
        warnings.warn(
            "with_repeatable_iterator() is deprecated and does nothing: readers can always be iterated more than once",
            DeprecationWarning,
            stacklevel=2,
        )
        if not repeatable:
            raise ValueError("a reader that can be iterated only once is no longer supported")
        return self

    # camelCase aliases (the pre-snake_case API); the same function objects as the snake_case methods
    def withEnabledStationFiltering(self, enableFiltering: bool) -> GribReader:  # noqa: N802, N803
        """Alias of :meth:`with_enabled_station_filtering` (keeps the old keyword name)."""
        return self.with_enabled_station_filtering(enableFiltering)

    withRepeatableIterator = with_repeatable_iterator

