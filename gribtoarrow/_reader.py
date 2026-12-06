"""Python layer of gribtoarrow.

Everything that needs eccodes lives in the compiled ``gribtoarrow._core`` module, which exchanges
Arrow data through the Arrow PyCapsule protocol. This module uses only pyarrow's *Python* API
(csv reading, casting, ``pyarrow.compute``) so the wheel is independent of the installed pyarrow version.
"""

from __future__ import annotations

import datetime
import os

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

_EPOCH = datetime.datetime(1970, 1, 1)

_LOCATION_FIELDS = {"lat": pa.float64(), "lon": pa.float64()}

_CONVERSION_FIELDS = {
    "parameterId": pa.int64(),
    "addition_value": pa.float64(),
    "subtraction_value": pa.float64(),
    "multiplication_value": pa.float64(),
    "division_value": pa.float64(),
    "ceiling_value": pa.float64(),
}

# In priority order: the first operation with a value wins. ceiling_value is not applied yet.
_OPERATIONS = (
    ("addition_value", pc.add),
    ("subtraction_value", pc.subtract),
    ("multiplication_value", pc.multiply),
    ("division_value", pc.divide),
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


def _to_table(obj) -> pa.Table:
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


def _read_csv(path, column_types=None) -> pa.Table:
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


def _require_columns(table: pa.Table, required, table_name: str) -> None:
    names = set(table.column_names)
    for col in required:
        if col not in names:
            raise InvalidSchemaException(f"Column {col} is not present in schema of table {table_name}")


def _cast_columns(table: pa.Table, field_types) -> pa.Table:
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


def _repeat(value, data_type, n: int) -> pa.Array:
    return pa.repeat(pa.scalar(value, data_type), n)


class GribMessage:
    """
    This class provides the ability to access attributes such as the parameterId

    There are two methods available to access the data:

    getData() - Will return all the data present in the values array for the message even if locations were defined in the reader
    getDataWithLocations() - Restricts the results which are within the bounds of the coordinates of the message and the locations
                            defined in the reader class

    A message also implements the Arrow PyCapsule protocol (``__arrow_c_stream__``) for the same data as
    getData(), so ``pyarrow.table(message)`` or ``polars.from_arrow(message)`` work directly.
    """

    __slots__ = ("_core", "_reader")

    def __init__(self, core_message: _core.GribMessage, reader: GribReader):
        self._core = core_message
        # keeps the reader (and its file / location caches) alive as long as the message
        self._reader = reader

    def getChronoDate(self) -> datetime.datetime:
        """Gets the date / time as a python Datetime object"""
        return _micros_to_datetime(self._core.getChronoDateMicros())

    def getObsDate(self) -> datetime.datetime:
        """Gets the Observation date / time as a python Datetime object"""
        return _micros_to_datetime(self._core.getObsDateMicros())

    def getPerturbationNumber(self) -> int:
        """The perturbation Number (same thing as model)"""
        return self._core.getModelNumber()

    def getData(self) -> pa.Table:
        """
        Gets the Data from the message

        Return 3 fields the value and the latitude and longitude or the value
        """
        return _to_table(self._core.getData())

    def __arrow_c_stream__(self, requested_schema=None):
        """Arrow PyCapsule protocol: the same data as getData(), without needing pyarrow."""
        return self._core.getData().__arrow_c_stream__(requested_schema)

    def getDataWithLocations(self) -> pa.Table:
        """Return the values constrained by the locations specified in table to restrict by when passed in the reader"""
        reader = self._reader
        key, data = self._core.getLocationValues()
        nearest = _to_table(data)
        n = nearest.num_rows

        passthrough = reader._passthrough.get(key)
        if passthrough is None:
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

    def __repr__(self) -> str:
        return f"<GribMessage id={self._core.getGribMessageId()} at {self._core.getObjectAddress()}>"


def _delegate(name: str, doc: str):
    def method(self, *args, **kwargs):
        return getattr(self._core, name)(*args, **kwargs)

    method.__name__ = name
    method.__qualname__ = f"GribMessage.{name}"
    method.__doc__ = doc
    return method


_MESSAGE_METHODS = {
    "getCodesHandleAddress": "Address of the underlying eccodes handle",
    "getObjectAddress": "Address of the underlying message object",
    "getParameterId": "The paramId (parameterId of the message)",
    "getGribMessageId": "The index of the message in the grib e.g. is this the first message, the 2nd message, the xth message etc..",
    "getModelNumber": "The model / perturbation Number.",
    "getStep": "The step interval e.g. 3 (often useful with getStepUnits()) e.g units might be h",
    "getStepUnits": "The step units e.g. h,d,m etc..",
    "getShortName": "The shortname e.g. tcc (total cloud cover), tp (total precipitation )",
    "getDate": "Gets the date of the message as a string\nIf you don't want to apply any conversion then use getChronoDate which will return a datetime object",
    "getDataType": "Gets the dataType of the message as a string",
    "getTime": "Gets the time of the message as a string\nIf you don't want to apply any conversion then use getChronoDate which will return a datetime object",
    "getDateNumeric": "Gets the date as a number / decimal\nIf you don't want to apply any conversion then use getChronoDate which will return a datetime object",
    "getTimeNumeric": "Gets the time as a number / decimal\nIf you don't want to apply any conversion then use getChronoDate which will return a datetime object",
    "getLatitudeOfFirstPoint": "Gets the Latitude of the first point in the message",
    "getLongitudeOfFirstPoint": "Gets the Longitude of the first point in the message",
    "getLatitudeOfLastPoint": "Gets the Latitude of the last point in the message",
    "getLongitudeOfLastPoint": "Gets the Longitude of the last point in the message",
    "getGridDefinitionTemplateNumber": "Gets the grid defintion template number",
    "iScansNegatively": "Return if the i(s) scan negatively in the grid",
    "jScansPositively": "Return if the j(s) scan positively in the grid",
    "getEditionNumber": "Return if the grib version e.g. 1/2",
    "getNumericParameterOrDefault": "Get the key passed to it or if the key is missing returns the user supplied default value",
    "getDoubleParameterOrDefault": "Get the key passed to it or if the key is missing returns the user supplied default value",
    "getStringParameterOrDefault": "Get the key passed to it or if the key is missing returns the user supplied default value",
    "tryGetKey": "Get the key passed to it or if the key is missing returns None",
}
for _name, _doc in _MESSAGE_METHODS.items():
    setattr(GribMessage, _name, _delegate(_name, _doc))


class GribReader:
    """
    Enables the easy conversion of data in the grib format to Apache Arrow.

    The main entry point is a class called GribReader
    """

    def __init__(self, filepath: str):
        """
        Creates a new Grib reader.

        Parameters
        ----------
        filepath (str): A string containing the full path of the grib file
        """
        self._core = _core.GribReader(os.fspath(filepath))
        self._locations: pa.Table | None = None
        # parameterId -> (pyarrow.compute function, operand)
        self._conversions: dict[int, tuple] = {}
        # id of a cached nearest point lookup (from the core) -> pass through location columns
        self._passthrough: dict[int, pa.Table] = {}

    def withEnabledStationFiltering(self, enableFiltering: bool) -> GribReader:
        """
        Enables location data filtering to be disabled

        Parameters
        ----------
        bool - If True filtering will be done based on the location data and the coorindates of the message
        """
        self._core.withEnabledStationFiltering(bool(enableFiltering))
        self._passthrough.clear()
        return self

    def withLocations(self, locations) -> GribReader:
        """
        Adds locations which will be filtered in each message.

        Parameters
        ----------
        locations: a path to a csv, or anything Arrow-like (pyarrow Table, polars DataFrame, anything exposing
                   __arrow_c_stream__) which contains a minimum of 2 columns called lat and lon

        The grib will be filtered by any of the coordinates given by lat and lon which are within the grid of
        the underlying message.
        Any additional columns passed in the table will be passed through in the results when getDataWithLocations
        is called on the message. e.g. if you passed a table with the columns "LocationName, Country, lat, lon" then
        the fields of LocationName and Country would also be present in the results of the message.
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

    def withConversions(self, conversions) -> GribReader:
        """
        Adds conversions which are applied to each message with a matching parameterId.

        Parameters
        ----------
        conversions: a path to a csv (with a header row and matching column names), or anything Arrow-like
                     (pyarrow Table, polars DataFrame ...) containing the columns:
        parameterId: int
        addition_value: int / float
        subtraction_value: int / float
        multiplication_value: int / float
        division_value: int / float
        ceiling_value:  int / float

        When the paramterId in the message matches a parameterId in this table the appropriate operation will occur.

        e.g. If you wanted to convert from Kelvin to Celcius you would pass a table which contained the parameterId and
        contained 273.15 in the column subtraction_value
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

    def withRepeatableIterator(self, repeatable: bool = True) -> GribReader:
        """Enables the message to be iterated multiple times."""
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
