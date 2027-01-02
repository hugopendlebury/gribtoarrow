"""The names of the variables in several conventions: the mapping table and the columns behind ``variable_names=`` (#73).

ecCodes already gives one ``shortName`` to most parameters whatever the producer (NCEP's APCP is ``tp``). This adds the
names other tools use, keyed by what the parameter *is* and never by its name:

* by ecCodes ``paramId``, which fixes the quantity and its units;
* by (centre, discipline, category, number) for the GRIB2 parameters ecCodes has no name for (``shortName`` is
  ``unknown`` and ``paramId`` 0), which HRRR has many of;
* by the variable's name for Zarr stores, which have neither (`from_zarr_name`).

The conventions:

``"eccodes"``
    The ecCodes ``shortName``: ``2t``, ``tp``.
``"noaa"``
    The NCEP abbreviations, as in wgrib2 and ``.idx`` files: ``TMP``, ``APCP``. They name a quantity without its
    height: 2 m temperature and temperature are both ``TMP``, told apart by the level columns.
``"canonical"``
    Readable names, those of ERA5 in the Climate Data Store where it has one: ``2m_temperature``,
    ``total_precipitation``.

A convention with no name for a parameter gives None, and the caller keeps the source's name. A name is only shared by
parameters of the same quantity, but **not always in the same units**: ``tp`` is in m from ECMWF (228) and in kg m**-2
from NCEP (228228). Parameters which look alike but are not are left without a name on purpose, e.g. ``ssrd`` (J m**-2,
accumulated) is not NOAA's ``DSWRF`` (W m**-2), and ``sde`` (the depth of the snow) is not ERA5's ``snow_depth`` (its
water equivalent).

The ``short_name`` and ``units`` are those of ecCodes 2.41; ``tests/test_variables.py`` checks those which the test
files have against the ecCodes the package is built with.
"""

from __future__ import annotations

import threading
import warnings
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal

import pyarrow as pa

from . import _settings
from ._located import repeat, repeat_string

__all__ = [
    "CONVENTIONS",
    "Convention",
    "Namer",
    "Parameter",
    "VariableNames",
    "add_columns",
    "find",
    "from_zarr_name",
    "name",
    "resolve",
    "strip",
]

Convention = Literal["eccodes", "noaa", "canonical"]
#: what ``variable_names=`` takes: off, a convention, or the user's own names by paramId or shortName
VariableNames = Literal["off", "eccodes", "noaa", "canonical"] | Mapping[int | str, str]
CONVENTIONS: tuple[Convention, ...] = ("eccodes", "noaa", "canonical")


@dataclass(frozen=True)
class Parameter:
    short_name: str | None  # of ecCodes; None if it has none
    units: str
    noaa: str | None = None
    canonical: str | None = None


_K, _MS, _PA, _KGM2, _M = "K", "m s**-1", "Pa", "kg m**-2", "m"
_WE, _J, _W, _PART, _PC = "m of water equivalent", "J m**-2", "W m**-2", "(0 - 1)", "%"
_RATE, _CODE = "kg m**-2 s**-1", "(Code table 4.222)"

#: ecCodes paramId -> the parameter
PARAMETERS: dict[int, Parameter] = {
    # temperature and humidity
    130: Parameter("t", _K, "TMP", "temperature"),
    167: Parameter("2t", _K, "TMP", "2m_temperature"),
    168: Parameter("2d", _K, "DPT", "2m_dewpoint_temperature"),
    3017: Parameter("dpt", _K, "DPT", "dewpoint_temperature"),
    3: Parameter("pt", _K, "POT", "potential_temperature"),
    235: Parameter("skt", _K, "SKINT", "skin_temperature"),
    34: Parameter("sst", _K, "WTMP", "sea_surface_temperature"),
    3015: Parameter("tmax", _K, "TMAX", "maximum_temperature"),
    3016: Parameter("tmin", _K, "TMIN", "minimum_temperature"),
    201: Parameter("mx2t", _K, "TMAX", "maximum_2m_temperature_since_previous_post_processing"),
    202: Parameter("mn2t", _K, "TMIN", "minimum_2m_temperature_since_previous_post_processing"),
    121: Parameter("mx2t6", _K, "TMAX"),
    122: Parameter("mn2t6", _K, "TMIN"),
    133: Parameter("q", "kg kg**-1", "SPFH", "specific_humidity"),
    174096: Parameter("2sh", "kg kg**-1", "SPFH", "2m_specific_humidity"),
    157: Parameter("r", _PC, "RH", "relative_humidity"),
    260242: Parameter("2r", _PC, "RH", "2m_relative_humidity"),
    # wind
    131: Parameter("u", _MS, "UGRD", "u_component_of_wind"),
    132: Parameter("v", _MS, "VGRD", "v_component_of_wind"),
    165: Parameter("10u", _MS, "UGRD", "10m_u_component_of_wind"),
    166: Parameter("10v", _MS, "VGRD", "10m_v_component_of_wind"),
    228246: Parameter("100u", _MS, "UGRD", "100m_u_component_of_wind"),
    228247: Parameter("100v", _MS, "VGRD", "100m_v_component_of_wind"),
    10: Parameter("ws", _MS, "WIND", "wind_speed"),
    207: Parameter("10si", _MS, "WIND", "10m_wind_speed"),
    260065: Parameter("gust", _MS, "GUST", "wind_gust"),
    135: Parameter("w", "Pa s**-1", "VVEL", "vertical_velocity"),
    260238: Parameter("wz", _MS, "DZDT"),  # upwards in m/s: not ERA5's vertical_velocity
    138: Parameter("vo", "s**-1", "RELV", "vorticity"),
    3041: Parameter("absv", "s**-1", "ABSV", "absolute_vorticity"),
    155: Parameter("d", "s**-1", "RELD", "divergence"),
    260073: Parameter("fricv", _MS, "FRICV", "friction_velocity"),
    # pressure and height
    134: Parameter("sp", _PA, "PRES", "surface_pressure"),
    54: Parameter("pres", _PA, "PRES", "pressure"),
    151: Parameter("msl", _PA, "PRMSL", "mean_sea_level_pressure"),
    260074: Parameter("prmsl", _PA, "PRMSL", "mean_sea_level_pressure"),
    260323: Parameter("mslma", _PA, "MSLMA"),  # another reduction to sea level: HRRR
    129: Parameter("z", "m**2 s**-2", "GP", "geopotential"),
    156: Parameter("gh", "gpm", "HGT", "geopotential_height"),
    228002: Parameter("orog", _M, "HGT", "orography"),
    159: Parameter("blh", _M, "HPBL", "boundary_layer_height"),
    # precipitation, amounts: in m (ECMWF) or in kg m**-2 (WMO, NCEP)
    228: Parameter("tp", _M, "APCP", "total_precipitation"),
    228228: Parameter("tp", _KGM2, "APCP", "total_precipitation"),
    143: Parameter("cp", _M, "ACPCP", "convective_precipitation"),
    228143: Parameter("cp", _KGM2, "ACPCP", "convective_precipitation"),
    3063: Parameter("acpcp", _KGM2, "ACPCP", "convective_precipitation"),
    142: Parameter("lsp", _M, "NCPCP", "large_scale_precipitation"),
    3062: Parameter("lsp", _KGM2, "NCPCP", "large_scale_precipitation"),
    260009: Parameter("ncpcp", _KGM2, "NCPCP", "large_scale_precipitation"),
    144: Parameter("sf", _WE, None, "snowfall"),
    228144: Parameter("sf", _KGM2, None, "snowfall"),
    260288: Parameter("frzr", _KGM2, "FRZR", "freezing_rain"),
    # precipitation, rates and types
    3059: Parameter("prate", _RATE, "PRATE", "precipitation_rate"),
    260048: Parameter("tprate", _RATE, "PRATE", "precipitation_rate"),
    260029: Parameter("crain", _CODE, "CRAIN", "categorical_rain"),
    260030: Parameter("cfrzr", _CODE, "CFRZR", "categorical_freezing_rain"),
    260031: Parameter("cicep", _CODE, "CICEP", "categorical_ice_pellets"),
    260032: Parameter("csnow", _CODE, "CSNOW", "categorical_snow"),
    # snow on the ground
    141: Parameter("sd", _WE, "WEASD", "snow_depth"),
    228141: Parameter("sd", _KGM2, "WEASD", "snow_depth"),
    260056: Parameter("sdwe", _KGM2, "WEASD", "snow_depth"),
    3066: Parameter("sde", _M, "SNOD"),
    260038: Parameter("snowc", _PC, "SNOWC", "snow_cover"),
    # clouds, water in the column
    164: Parameter("tcc", _PART, "TCDC", "total_cloud_cover"),
    228164: Parameter("tcc", _PC, "TCDC", "total_cloud_cover"),
    186: Parameter("lcc", _PART, "LCDC", "low_cloud_cover"),
    3073: Parameter("lcc", _PC, "LCDC", "low_cloud_cover"),
    187: Parameter("mcc", _PART, "MCDC", "medium_cloud_cover"),
    3074: Parameter("mcc", _PC, "MCDC", "medium_cloud_cover"),
    188: Parameter("hcc", _PART, "HCDC", "high_cloud_cover"),
    3075: Parameter("hcc", _PC, "HCDC", "high_cloud_cover"),
    136: Parameter("tcw", _KGM2, "TCWAT", "total_column_water"),
    137: Parameter("tcwv", _KGM2, "PWAT", "total_column_water_vapour"),
    3054: Parameter("pwat", _KGM2, "PWAT", "total_column_water_vapour"),
    # convection, visibility, radar
    59: Parameter("cape", "J kg**-1", "CAPE", "convective_available_potential_energy"),
    228001: Parameter("cin", "J kg**-1", "CIN", "convective_inhibition"),
    3020: Parameter("vis", _M, "VIS", "visibility"),
    260389: Parameter("refd", "dB", "REFD", "radar_reflectivity"),
    260390: Parameter("refc", "dB", "REFC", "composite_radar_reflectivity"),
    # radiation and heat. ECMWF accumulates energy (J m**-2), NCEP has fluxes (W m**-2): different quantities. The signs
    # of the net fluxes of heat differ too (ECMWF downwards, NCEP upwards), so those of NCEP have no canonical name
    169: Parameter("ssrd", _J, None, "surface_solar_radiation_downwards"),
    175: Parameter("strd", _J, None, "surface_thermal_radiation_downwards"),
    176: Parameter("ssr", _J, None, "surface_net_solar_radiation"),
    177: Parameter("str", _J, None, "surface_net_thermal_radiation"),
    178: Parameter("tsr", _J, None, "top_net_solar_radiation"),
    179: Parameter("ttr", _J, None, "top_net_thermal_radiation"),
    146: Parameter("sshf", _J, None, "surface_sensible_heat_flux"),
    147: Parameter("slhf", _J, None, "surface_latent_heat_flux"),
    260087: Parameter("sdswrf", _W, "DSWRF"),
    260088: Parameter("suswrf", _W, "USWRF"),
    260097: Parameter("sdlwrf", _W, "DLWRF"),
    260098: Parameter("sulwrf", _W, "ULWRF"),
    231: Parameter("ishf", _W, "SHTFL"),
    260002: Parameter("slhtf", _W, "LHTFL"),
    # others of HRRR, by their NCEP name only
    260027: Parameter("hail", "m", "HAIL"),
    237138: Parameter("max_vo", "s**-1", "RELV"),
    260125: Parameter("hlcy", "m**2 s**-2", "HLCY"),
    3045: Parameter("vucsh", "s**-1", "VUCSH"),
    3046: Parameter("vvcsh", "s**-1", "VVCSH"),
    260136: Parameter("veril", "kg m**-1", "VIL"),
    260391: Parameter("ltng", "dimensionless", "LTNG"),
    260187: Parameter("mstav", "%", "MSTAV"),
    260189: Parameter("cnwat", "kg m**-2", "CNWAT"),
    400000: Parameter("mdens", "kg m**-3", "MASSDEN"),
    237207: Parameter("max_10si", "m s**-1", "WIND"),
    260035: Parameter("cpofp", "%", "CPOFP"),
    260175: Parameter("ssrun", "kg m**-2", "SSRUN"),
    260174: Parameter("bgrun", "kg m**-2", "BGRUN"),
    260180: Parameter("veg", "%", "VEG"),
    260373: Parameter("lai", "Numeric", "LAI"),
    260186: Parameter("gflux", "W m**-2", "GFLUX"),
    260439: Parameter("vgtyp", "Integer(0-13)", "VGTYP"),
    260127: Parameter("lftx", "K", "LFTX"),
    457000: Parameter("aod", "Numeric", "AOTK"),
    231045: Parameter("pcdb", "Pa", "PRES"),
    260345: Parameter("cfnsf", "W m**-2", "CFNSF"),
    260346: Parameter("vbdsf", "W m**-2", "VBDSF"),
    260347: Parameter("vddsf", "W m**-2", "VDDSF"),
    260070: Parameter("ustm", "m s**-1", "USTM"),
    260071: Parameter("vstm", "m s**-1", "VSTM"),
    260128: Parameter("4lftx", "K", "4LFTX"),
    260325: Parameter("plpl", "Pa", "PLPL"),
    260330: Parameter("layth", "m", "LAYTH"),
    7001305: Parameter("SBT123", "K", "SBT123"),
    7001306: Parameter("SBT124", "K", "SBT124"),
    7001301: Parameter("SBT113", "K", "SBT113"),
    7001302: Parameter("SBT114", "K", "SBT114"),
    # time means: what ``rate=True`` gives for the accumulations
    235055: Parameter("avg_tprate", _RATE, "PRATE", "mean_total_precipitation_rate"),
    235030: Parameter("avg_cpr", _RATE, "CPRAT", "mean_convective_precipitation_rate"),
    235029: Parameter("avg_lsprate", _RATE, None, "mean_large_scale_precipitation_rate"),
    235031: Parameter("avg_tsrwe", _RATE, None, "mean_snowfall_rate"),
    235035: Parameter("avg_sdswrf", _W, "DSWRF", "mean_surface_downward_short_wave_radiation_flux"),
    235036: Parameter("avg_sdlwrf", _W, "DLWRF", "mean_surface_downward_long_wave_radiation_flux"),
    235037: Parameter("avg_snswrf", _W, None, "mean_surface_net_short_wave_radiation_flux"),
    235038: Parameter("avg_snlwrf", _W, None, "mean_surface_net_long_wave_radiation_flux"),
    # the surface
    172: Parameter("lsm", _PART, "LAND", "land_sea_mask"),
    31: Parameter("ci", _PART, "ICEC", "sea_ice_cover"),
    244: Parameter("fsr", _M, "SFCR", "forecast_surface_roughness"),
    182: Parameter("e", _WE, None, "evaporation"),
    205: Parameter("ro", _M, None, "runoff"),
}

#: (discipline, category, number) of GRIB2 parameters ecCodes 2.41 has no name for. Numbers from 192 are NCEP's own, and
#: only mean this in a message of centre ``kwbc``
UNNAMED: dict[tuple[int, int, int], Parameter] = {
    (0, 1, 29): Parameter(None, _M, "ASNOW", "total_snowfall_depth"),
    (0, 1, 69): Parameter(None, _KGM2, "TCOLW", "total_column_cloud_water"),
    (0, 1, 70): Parameter(None, _KGM2, "TCOLI", "total_column_cloud_ice"),
    (0, 1, 74): Parameter(None, _KGM2, "TCOLG", "total_column_graupel"),
    (0, 1, 227): Parameter(None, _KGM2, "FROZR"),
    (0, 1, 242): Parameter(None, _PC, "RHPW"),
    (0, 2, 220): Parameter(None, _MS, "MAXUVV"),
    (0, 2, 221): Parameter(None, _MS, "MAXDVV"),
    (0, 2, 222): Parameter(None, _MS, "MAXUW"),
    (0, 2, 223): Parameter(None, _MS, "MAXVW"),
    (0, 4, 8): Parameter(None, _W, "USWRF"),  # ecCodes names it at the surface only
    (0, 5, 4): Parameter(None, _W, "ULWRF"),
    (0, 7, 199): Parameter(None, "m**2 s**-2", "MXUPHL"),
    (0, 7, 200): Parameter(None, "m**2 s**-2", "MNUPHL"),
    (0, 7, 204): Parameter(None, "m**2 s**-2", "EFHL"),
    (0, 7, 205): Parameter(None, "Numeric", "ESP"),
    (0, 7, 206): Parameter(None, "degree", "CANGLE"),
    (0, 16, 3): Parameter(None, _M, "RETOP", "radar_echo_top"),
    (0, 16, 198): Parameter(None, "dB", "MAXREF"),
    (0, 17, 0): Parameter(None, "m**-2 s**-1", "LTNGSD"),
    (0, 20, 1): Parameter(None, _KGM2, "COLMD"),
    (2, 0, 231): Parameter(None, _PC, "VEGMIN"),
    (2, 0, 232): Parameter(None, _PC, "VEGMAX"),
}

#: cfgrib's variable names (ecCodes ``cfVarName``) where they are not the shortName -> paramId
_CF_NAMES = {"t2m": 167, "d2m": 168, "u10": 165, "v10": 166, "u100": 228246, "v100": 228247, "si10": 207, "sh2": 174096,
             "r2": 260242}  # fmt: skip

#: names a Zarr store may use -> paramId. Not the short names: ``t``, ``d`` or ``r`` may be anything in a store. The first
#: paramId wins where several share a name: they have the same names in every convention but the units may differ
_ZARR_NAMES = {p.canonical: i for i, p in reversed(PARAMETERS.items()) if p.canonical is not None} | _CF_NAMES


def _integer(value: object) -> int | None:
    return int(value) if isinstance(value, (int, float)) and not isinstance(value, bool) and value == value else None


def find(
    param_id: object, centre: object = None, discipline: object = None, category: object = None, number: object = None
) -> Parameter | None:
    """The parameter with this paramId, else (paramId 0 or None) the one with these GRIB2 numbers, else None."""
    key = _integer(param_id)
    if key:
        return PARAMETERS.get(key)
    numbers = _integer(discipline), _integer(category), _integer(number)
    if None in numbers:
        return None
    local = any(n is not None and n >= 192 for n in numbers)
    return None if local and centre != "kwbc" else UNNAMED.get(numbers)


def from_zarr_name(variable: str) -> Parameter | None:
    """The parameter of a Zarr variable which records no ``GRIB_paramId``, by its ERA5 or cfgrib name, else None. Its
    units are not those of the store: read them from the array's attributes."""
    param_id = _ZARR_NAMES.get(variable)
    return None if param_id is None else PARAMETERS[param_id]


def name(parameter: Parameter | None, convention: Convention) -> str | None:
    """The name of ``parameter`` in ``convention``, None if it has none there."""
    if parameter is None:
        return None
    return {"eccodes": parameter.short_name, "noaa": parameter.noaa, "canonical": parameter.canonical}[convention]


class Namer:
    """The ``variable_names`` setting of one `to_table` / `to_parquet`: names the fields, from several threads, and
    remembers those the convention has no name for, to report them once at the end (`warn`)."""

    def __init__(self, names: Convention | Mapping[int | str, str]) -> None:
        self._names = names
        self._unnamed: dict[str, None] = {}
        self._warned: set[str] = set()
        self._lock = threading.Lock()

    def name(self, short_name: str, param_id: int | None, parameter: Parameter | None, label: str | None = None) -> str:
        """The name of a field, its ``short_name`` if there is no other. ``label`` is how `warn` shows it; None for a
        name the user chose, which is not reported."""
        if isinstance(self._names, Mapping):
            found = self._names.get(param_id) if param_id else None
            return found or self._names.get(short_name) or short_name
        found = name(parameter, self._names)
        if found is None and self._names == "eccodes" and param_id:
            found = short_name  # a parameter of ecCodes, which the table does not list: it has its name already
        if found is not None:
            return found
        if label is not None:
            with self._lock:
                self._unnamed[label] = None
        return short_name

    def warn(self) -> None:
        """One warning for the variables which kept the name of the source, without those of an earlier warning."""
        with self._lock:
            new = sorted(self._unnamed.keys() - self._warned)
            self._warned.update(new)
        if new:
            warnings.warn(
                f"variable_names={self._names!r} has no name for {len(new)} variable(s), which keep their "
                f"shortName: {', '.join(new)}",
                UserWarning,
                stacklevel=3,
            )


def resolve(names: VariableNames | None, reader: Any = None) -> Namer | None:
    """The `Namer` of a call (its ``variable_names=`` argument, else the setting of ``reader``, else the default chain),
    None if it is off."""
    value = _settings.resolve("variable_names", names, reader)
    return None if value == "off" else Namer(value)


#: marks the columns `add_columns` made, so that `strip` leaves a user's own column of that name alone
_MARK = {b"gribtoarrow:variable_names": b"1"}
#: the columns of `add_columns`
COLUMNS = ("variable", "units")


def add_columns(table: pa.Table, variable: str, units: str | None) -> pa.Table:
    """``table`` with the ``variable`` and ``units`` columns after ``shortName``."""
    names = table.column_names
    taken = [c for c in COLUMNS if c in names]
    if taken:
        raise ValueError(
            f"variable_names= adds the columns 'variable' and 'units', but the table already has a column {taken[0]!r}: "
            "rename it (in the locations, the shapes' properties or keep=) or use variable_names='off'"
        )
    n = table.num_rows
    at = names.index("shortName") + 1 if "shortName" in names else 0
    for offset, (column, value) in enumerate(zip(COLUMNS, (variable, units), strict=True)):
        if value is None:
            array = pa.DictionaryArray.from_arrays(repeat(None, pa.int8(), n), pa.array([], pa.string()), safe=False)
        else:
            array = repeat_string(value, n)
        table = table.add_column(at + offset, pa.field(column, array.type, metadata=_MARK), array)
    return table


def strip(table: pa.Table) -> pa.Table:
    """``table`` without the columns of `add_columns`: a table made from it (a rate, a wind speed) has other variables
    and units, which they would describe wrongly."""
    mark = next(iter(_MARK))
    made = [f.name for f in table.schema if f.name in COLUMNS and mark in (f.metadata or {})]
    return table.drop_columns(made) if made else table
