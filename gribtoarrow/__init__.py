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
from ._ensemble import ensemble_statistics, ensemble_statistics_fields
from ._heights import add_heights
from ._longitudes import get_longitudes, longitudes, set_longitudes
from ._names import column_names, get_column_names, set_column_names
from ._notebook import table_widget
from ._open import open, summarize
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
from ._scan import GribDataset, grib_dataset, scan_grib
from ._settings import Setting, get_defaults, set_defaults, settings
from ._summary import Summary
from ._table import TableField, TableReader, export_grids, open_table
from ._table_requirements import TableCheck
from ._thermo import (
    apparent_temperature,
    apparent_temperature_fields,
    apparent_temperature_from,
    dewpoint,
    dewpoint_fields,
    dewpoint_from_relative_humidity,
    equivalent_potential_temperature,
    equivalent_potential_temperature_fields,
    equivalent_potential_temperature_from,
    heat_index,
    heat_index_fields,
    heat_index_temperature,
    mixing_ratio_from_specific_humidity,
    potential_temperature,
    potential_temperature_fields,
    potential_temperature_from,
    relative_humidity,
    relative_humidity_fields,
    relative_humidity_from_dewpoint,
    saturation_vapour_pressure,
    specific_humidity_from_mixing_ratio,
    vapour_pressure_from_specific_humidity,
    wind_chill,
    wind_chill_fields,
    wind_chill_temperature,
)
from ._view import TableView
from ._weighted import weighted_mean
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
    "GribDataset",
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
    "Summary",
    "TableField",
    "TableCheck",
    "TableReader",
    "TableView",
    "UnableToCreateArrowTableReaderException",
    "ZarrField",
    "ZarrReader",
    "column_names",
    "export_grids",
    "get_column_names",
    "geometry",
    "grib_dataset",
    "get_longitudes",
    "h3",
    "index",
    "longitudes",
    "normalise_lonlat",
    "open",
    "open_table",
    "read_index",
    "scan_grib",
    "set_column_names",
    "set_defaults",
    "get_defaults",
    "settings",
    "Setting",
    "set_longitudes",
    "shapes",
    "summarize",
    "table_widget",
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
    "apparent_temperature",
    "apparent_temperature_fields",
    "apparent_temperature_from",
    "mixing_ratio_from_specific_humidity",
    "specific_humidity_from_mixing_ratio",
    "potential_temperature",
    "potential_temperature_fields",
    "potential_temperature_from",
    "equivalent_potential_temperature",
    "equivalent_potential_temperature_fields",
    "equivalent_potential_temperature_from",
    "saturation_vapour_pressure",
    "vapour_pressure_from_specific_humidity",
    "add_heights",
    "Derivation",
    "DerivedField",
    "averaged",
    "combined_extremes",
    "deaccumulate",
    "deaccumulate_fields",
    "deaccumulated",
    "degree_days",
    "ensemble_statistics",
    "ensemble_statistics_fields",
    "time_degree_days",
    "time_degree_days_fields",
    "time_extremes",
    "time_extremes_fields",
    "time_mean",
    "time_mean_fields",
    "weighted_mean",
]
