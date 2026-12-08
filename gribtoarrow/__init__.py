from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("gribtoarrow")
except PackageNotFoundError:
    __version__ = "0.0.0+unknown"

from . import (
    _winpath,  # noqa: F401  (must run before the compiled module is imported)
    geometry,
    index,
    shapes,
    timezones,
)
from ._api import Field, FieldReader
from ._core import (
    ArrowGenericException,
    CodesGetDoubleValuesAsArrayException,
    GribException,
    InvalidCSVException,
    InvalidSchemaException,
    MemoryAllocationException,
    NearestIndex,
    NoSuchGribFileException,
    NoSuchLocationsFileException,
    UnableToCreateArrowTableReaderException,
)
from ._open import open
from ._parquet import ParquetResult
from ._reader import GribMessage, GribReader
from ._remote import RangeRequestError
from ._wind import wind, wind_fields, wind_from_components
from ._zarr import ZarrField, ZarrReader
from .index import read_index

__all__ = [
    "ArrowGenericException",
    "CodesGetDoubleValuesAsArrayException",
    "Field",
    "FieldReader",
    "GribException",
    "GribMessage",
    "GribReader",
    "InvalidCSVException",
    "InvalidSchemaException",
    "MemoryAllocationException",
    "NearestIndex",
    "NoSuchGribFileException",
    "NoSuchLocationsFileException",
    "ParquetResult",
    "RangeRequestError",
    "UnableToCreateArrowTableReaderException",
    "ZarrField",
    "ZarrReader",
    "geometry",
    "index",
    "open",
    "read_index",
    "shapes",
    "timezones",
    "wind",
    "wind_fields",
    "wind_from_components",
]
