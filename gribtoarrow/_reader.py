"""Python layer of gribtoarrow.

Everything that needs eccodes lives in the compiled ``gribtoarrow._core`` module, which exchanges
Arrow data through the Arrow PyCapsule protocol. This module uses only pyarrow's *Python* API
(csv reading, casting, ``pyarrow.compute``) so the wheel is independent of the installed pyarrow version.
"""

from __future__ import annotations

import datetime
import math
import os
from collections.abc import Callable, Iterable, Sequence
from typing import Any, Union

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv

from . import _core
from ._core import (
    ArrowGenericException,
    InvalidCSVException,
    InvalidSchemaException,
    NoSuchLocationsFileException,
)
from ._remote import ByteRange, RangeSource, fetch_ranges
from .index import Where, read_index, select_rows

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


def _view_to_plain(table: pa.Table) -> pa.Table:
    """Cast string_view / binary_view columns (e.g. from polars) to large_string / large_binary.

    Not every pyarrow compute kernel (such as take) supports the view types yet."""
    if not hasattr(pa, "string_view"):  # pyarrow < 16 has no view types at all
        return table
    for i, field in enumerate(table.schema):
        if field.type == pa.string_view():
            table = table.set_column(i, field.name, table.column(i).cast(pa.large_string()))
        elif field.type == pa.binary_view():
            table = table.set_column(i, field.name, table.column(i).cast(pa.large_binary()))
    return table


def _to_table(obj: Any) -> pa.Table:
    """Normalise anything Arrow-like (pyarrow, polars, duckdb ... via ``__arrow_c_stream__``) to a pyarrow Table."""
    if isinstance(obj, pa.Table):
        return obj
    if isinstance(obj, pa.RecordBatch):
        return pa.Table.from_batches([obj])
    if not hasattr(pa, "string_view") and hasattr(obj, "to_arrow"):
        # pyarrow < 16 cannot import the view types (e.g. polars' string_view) that a C stream may carry,
        # while to_arrow() (polars, ...) gives the classic types
        return obj.to_arrow()
    if hasattr(obj, "__arrow_c_stream__"):
        if hasattr(pa.RecordBatchReader, "from_stream"):  # pyarrow >= 15
            table = pa.RecordBatchReader.from_stream(obj).read_all()
        else:  # pyarrow 14 can import the capsule but has no public from_stream
            table = pa.RecordBatchReader._import_from_c_capsule(obj.__arrow_c_stream__()).read_all()
        return _view_to_plain(table)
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


def _micros_to_datetime(micros: int) -> datetime.datetime:
    # naive datetime holding the UTC wall clock fields (never depends on the local time zone)
    return _EPOCH + datetime.timedelta(microseconds=micros)


def _repeat(value: Any, data_type: pa.DataType, n: int) -> pa.Array:
    return pa.repeat(pa.scalar(value, data_type), n)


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

    def get_data(self) -> pa.Table:
        """
        Gets the data from the message.

        Returns
        -------
        pyarrow.Table
            Three columns: the value, the latitude and the longitude of every grid point.
        """
        return _to_table(self._core.getData())

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        """Arrow PyCapsule protocol: the same data as `get_data`, without needing pyarrow."""
        return self._core.getData().__arrow_c_stream__(requested_schema)

    def get_data_with_locations(self) -> pa.Table:
        """
        Gets the values at the locations given to `GribReader.with_locations` which are within the message.

        Returns
        -------
        pyarrow.Table
            The pass through columns of the locations, followed by parameterId, modelNo, forecast_date,
            datetime, distance, nearestlatitude, nearestlongitude and value.
        """
        reader = self._reader
        key, data = self._core.getLocationValues()
        nearest = _to_table(data)
        n = nearest.num_rows

        passthrough = reader._passthrough.get(key)
        if passthrough is None:
            if reader._locations is None:  # pragma: no cover - the core only returns keys once locations are set
                raise ArrowGenericException("No locations have been set on the reader")
            rows = nearest.column("row_index").combine_chunks()
            passthrough = reader._locations.take(rows)
            reader._passthrough[key] = passthrough

        values = nearest.column("value")
        conversion = reader._conversions.get(self._core.getParameterId())
        if conversion is not None:
            operation, operand = conversion
            values = operation(values, pa.scalar(operand, pa.float64()))

        timestamp = pa.timestamp("us")
        names = list(passthrough.column_names)
        columns = list(passthrough.columns)
        for name, column in (
            ("parameterId", _repeat(self._core.getParameterId(), pa.int32(), n)),
            ("modelNo", _repeat(self._core.getModelNumber(), pa.uint8(), n)),
            ("forecast_date", _repeat(self._core.getChronoDateMicros(), timestamp, n)),
            ("datetime", _repeat(self._core.getObsDateMicros(), timestamp, n)),
            ("distance", nearest.column("distance")),
            ("nearestlatitude", nearest.column("nearestlatitude")),
            ("nearestlongitude", nearest.column("nearestlongitude")),
            ("value", values),
        ):
            names.append(name)
            columns.append(column)
        return pa.Table.from_arrays(
            [c if isinstance(c, pa.ChunkedArray) else pa.chunked_array([c], type=c.type) for c in columns],
            names=names,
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

    def __repr__(self) -> str:
        return f"<GribMessage id={self._core.getGribMessageId()} at {self._core.getObjectAddress()}>"

    # camelCase aliases (the pre-snake_case API); the same function objects as the snake_case methods
    getChronoDate = get_chrono_date
    getObsDate = get_obs_date
    getPerturbationNumber = get_perturbation_number
    getData = get_data
    getDataWithLocations = get_data_with_locations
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


class GribReader:
    """
    Enables the easy conversion of data in the grib format to Apache Arrow.

    The main entry point is a class called GribReader. Iterate over it to get `GribMessage` objects.
    The ``with_*`` methods configure the reader and return it, so they can be chained.

    The old camelCase names (``withLocations`` ...) are kept as aliases of the snake_case methods.
    """

    def __init__(self, filepath: str | os.PathLike[str]) -> None:
        """
        Creates a new Grib reader.

        Parameters
        ----------
        filepath : str or os.PathLike
            The full path of the grib file.
        """
        self._core = _core.GribReader(os.fspath(filepath))
        self._init_state()

    def _init_state(self) -> None:
        self._locations: pa.Table | None = None
        # parameterId -> (pyarrow.compute function, operand)
        self._conversions: dict[int, tuple[Callable[..., Any], float]] = {}
        # id of a cached nearest point lookup (from the core) -> pass through location columns
        self._passthrough: dict[int, pa.Table] = {}

    @classmethod
    def from_bytes(cls, data: bytes | bytearray | memoryview | Any) -> GribReader:
        """
        Creates a reader over GRIB data held in memory.

        Parameters
        ----------
        data : bytes, bytearray, memoryview or any object supporting the buffer protocol
            One or several concatenated GRIB messages, GRIB1 and / or GRIB2.

        Returns
        -------
        GribReader
            Behaves exactly like a reader of a file: iteration, ``with_locations``, ``with_conversions``,
            ``with_repeatable_iterator`` and the Arrow stream all work.

        Raises
        ------
        GribException
            If ``data`` is empty or holds no GRIB message.

        Notes
        -----
        The bytes are **copied** when the reader is created. The reader and the messages it hands out never refer
        to your buffer, so you can modify, resize or free it straight away. (The copy keeps the lifetime rules
        simple and costs one memcpy, small next to decoding.) Needs ``fmemopen``, so Linux and macOS.
        """
        reader = cls.__new__(cls)
        reader._core = _core.GribReader(memoryview(data))
        reader._init_state()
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
        return cls.from_bytes(data)

    @classmethod
    def from_url(
        cls,
        url: str | os.PathLike[str],
        index: str | os.PathLike[str] | pa.Table | None = None,
        where: Where | None = None,
        *,
        max_workers: int = 8,
        timeout: float = 30.0,
        storage_options: dict[str, Any] | None = None,
    ) -> GribReader:
        """
        Creates a reader over the messages of a remote GRIB file selected through its index, downloading only those.

        Parameters
        ----------
        url : str or os.PathLike
            The GRIB file: an http(s) URL (e.g. NOAA GFS / HRRR on AWS), a local path, or an fsspec URL.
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
        location = os.fspath(url)
        table: pa.Table | None
        if isinstance(index, pa.Table):
            table = index
        elif index is not None:
            table = read_index(index, timeout=timeout)
        else:
            table = None
            errors: list[str] = []
            for candidate in (location + ".idx", location.rsplit(".", 1)[0] + ".index"):
                try:
                    table = read_index(candidate, timeout=timeout)
                    break
                except (OSError, ImportError, ValueError) as e:
                    errors.append(f"{candidate}: {e}")
            if table is None:
                raise OSError("Unable to find an index for " + location + ", tried " + "; ".join(errors))
        rows = select_rows(table, where)
        if not rows:
            raise ValueError("No index row matches the where selection")
        offsets = table.column("offset").to_pylist()
        lengths = table.column("length").to_pylist()
        return cls.from_ranges(
            location,
            [(offsets[i], lengths[i]) for i in rows],
            max_workers=max_workers,
            timeout=timeout,
            storage_options=storage_options,
        )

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
        self._passthrough.clear()
        return self

    def with_locations(self, locations: TableLike) -> GribReader:
        """
        Adds locations which will be filtered in each message.

        Parameters
        ----------
        locations : str, os.PathLike or Arrow-like
            A path to a csv, or anything Arrow-like (pyarrow Table, polars DataFrame, anything exposing
            ``__arrow_c_stream__``) which contains a minimum of 2 columns called lat and lon.

        Returns
        -------
        GribReader
            This reader, so calls can be chained.

        Notes
        -----
        The grib will be filtered by any of the coordinates given by lat and lon which are within the grid of
        the underlying message.
        Any additional columns passed in the table will be passed through in the results when
        `GribMessage.get_data_with_locations` is called. e.g. if you passed a table with the columns
        "LocationName, Country, lat, lon" then the fields LocationName and Country would also be present
        in the results of the message.
        """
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

        self._core.setLocations(table.column("lat").combine_chunks(), table.column("lon").combine_chunks())
        self._locations = table
        self._passthrough.clear()
        return self

    def with_conversions(self, conversions: TableLike) -> GribReader:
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

    def with_repeatable_iterator(self, repeatable: bool = True) -> GribReader:
        """
        Enables the reader to be iterated multiple times.

        Parameters
        ----------
        repeatable : bool, default True

        Returns
        -------
        GribReader
            This reader, so calls can be chained.
        """
        self._core.withRepeatableIterator(bool(repeatable))
        return self

    def __iter__(self) -> GribReader:
        self._core.startIteration()
        return self

    def __next__(self) -> GribMessage:
        message = self._core.next()
        if message is None:
            raise StopIteration
        return GribMessage(message, self)

    # camelCase aliases (the pre-snake_case API); the same function objects as the snake_case methods
    def withEnabledStationFiltering(self, enableFiltering: bool) -> GribReader:  # noqa: N802, N803
        """Alias of :meth:`with_enabled_station_filtering` (keeps the old keyword name)."""
        return self.with_enabled_station_filtering(enableFiltering)

    withLocations = with_locations
    withConversions = with_conversions
    withRepeatableIterator = with_repeatable_iterator
