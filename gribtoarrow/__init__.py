from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("gribtoarrow")
except PackageNotFoundError:
    __version__ = "0.0.0+unknown"

from . import (
    _winpath,  # noqa: F401  (must run before the compiled module is imported)
    geometry,
    h3,
    index,
    shapes,
    timezones,
)
from ._api import Field, FieldReader
from ._coords import normalise_lonlat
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
from ._derived import (
    Derivation,
    DerivedField,
    averaged,
    combined_extremes,
    deaccumulated,
    degree_days,
)
from ._longitudes import get_longitudes, longitudes, set_longitudes
from ._names import column_names, get_column_names, set_column_names
from ._open import open
from ._parquet import ParquetResult
from ._precip import (
    PRECIP_TYPES,
    precip_type,
    precip_type_fields,
    snow_depth,
    snow_depth_fields,
    snow_to_liquid_ratio,
)
from ._reader import GribMessage, GribReader
from ._remote import RangeRequestError
from ._thermo import (
    dewpoint,
    dewpoint_fields,
    dewpoint_from_relative_humidity,
    heat_index,
    heat_index_fields,
    heat_index_temperature,
    relative_humidity,
    relative_humidity_fields,
    relative_humidity_from_dewpoint,
    saturation_vapour_pressure,
    vapour_pressure_from_specific_humidity,
    wind_chill,
    wind_chill_fields,
    wind_chill_temperature,
)
from ._wind import rotate_wind, wind, wind_fields, wind_from_components
from ._windows import (
    deaccumulate,
    deaccumulate_fields,
    time_degree_days,
    time_degree_days_fields,
    time_extremes,
    time_extremes_fields,
    time_mean,
    time_mean_fields,
)
from ._zarr import ZarrField, ZarrReader
from .grid import Grid
from .index import read_index

__all__ = [
    "ArrowGenericException",
    "CodesGetDoubleValuesAsArrayException",
    "Field",
    "FieldReader",
    "GribException",
    "Grid",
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
    "column_names",
    "get_column_names",
    "geometry",
    "get_longitudes",
    "h3",
    "index",
    "longitudes",
    "normalise_lonlat",
    "open",
    "read_index",
    "set_column_names",
    "set_longitudes",
    "shapes",
    "timezones",
    "rotate_wind",
    "wind",
    "wind_fields",
    "wind_from_components",
    "PRECIP_TYPES",
    "precip_type",
    "precip_type_fields",
    "snow_depth",
    "snow_depth_fields",
    "snow_to_liquid_ratio",
    "relative_humidity",
    "relative_humidity_fields",
    "relative_humidity_from_dewpoint",
    "dewpoint",
    "dewpoint_fields",
    "dewpoint_from_relative_humidity",
    "wind_chill",
    "wind_chill_fields",
    "wind_chill_temperature",
    "heat_index",
    "heat_index_fields",
    "heat_index_temperature",
    "saturation_vapour_pressure",
    "vapour_pressure_from_specific_humidity",
    "Derivation",
    "DerivedField",
    "averaged",
    "combined_extremes",
    "deaccumulate",
    "deaccumulate_fields",
    "deaccumulated",
    "degree_days",
    "time_degree_days",
    "time_degree_days_fields",
    "time_extremes",
    "time_extremes_fields",
    "time_mean",
    "time_mean_fields",
]
