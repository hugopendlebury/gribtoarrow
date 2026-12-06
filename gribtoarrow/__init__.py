from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("gribtoarrow")
except PackageNotFoundError:
    __version__ = "0.0.0+unknown"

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
from ._reader import GribMessage, GribReader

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
    "UnableToCreateArrowTableReaderException",
]
