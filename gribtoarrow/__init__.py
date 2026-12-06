from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("gribtoarrow")
except PackageNotFoundError:
    __version__ = "0.0.0+unknown"

from . import index
from ._core import (
    ArrowGenericException,
    CodesGetDoubleValuesAsArrayException,
    GribException,
    InvalidCSVException,
    InvalidSchemaException,
    MemoryAllocationException,
    NoSuchGribFileException,
    NoSuchLocationsFileException,
    UnableToCreateArrowTableReaderException,
)
from ._parquet import ParquetResult
from ._reader import GribMessage, GribReader
from ._remote import RangeRequestError
from .index import read_index

__all__ = [
    "ArrowGenericException",
    "CodesGetDoubleValuesAsArrayException",
    "GribException",
    "GribMessage",
    "GribReader",
    "InvalidCSVException",
    "InvalidSchemaException",
    "MemoryAllocationException",
    "NoSuchGribFileException",
    "NoSuchLocationsFileException",
    "ParquetResult",
    "RangeRequestError",
    "UnableToCreateArrowTableReaderException",
    "index",
    "read_index",
]
