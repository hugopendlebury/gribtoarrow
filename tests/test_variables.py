"""The mapping table of variable names (gribtoarrow._variables), checked with the ecCodes the package is built with on
the files of tests/. An ecCodes which renames a parameter or changes its units fails here."""

from pathlib import Path

import pytest

from gribtoarrow import GribReader
from gribtoarrow._variables import (
    CONVENTIONS,
    PARAMETERS,
    UNNAMED,
    Parameter,
    find,
    from_zarr_name,
    name,
)

HERE = Path(__file__).parent
FILES = ("rate_parameters.grib2", "gep01.t00z.pgrb2a.0p50.f003", "windows_hrrr.grib2", "windows_gfs_f003.grib2")
NUMBERS = ("centre", "discipline", "parameterCategory", "parameterNumber")


@pytest.fixture(scope="module")
def messages():
    return [
        {k: m.try_get_key(k) for k in ("paramId", "shortName", "units", *NUMBERS)}
        for file in FILES
        for m in GribReader(str(HERE / file))
    ]


def _find(message):
    return find(message["paramId"], *(message[k] for k in NUMBERS))


def test_short_names_and_units_are_those_of_eccodes(messages):
    checked = set()
    for m in messages:
        parameter = PARAMETERS.get(m["paramId"])
        if parameter is not None:
            assert (m["shortName"], m["units"]) == (parameter.short_name, parameter.units), m
            checked.add(m["paramId"])
    assert {167, 228, 228228, 3015, 3016} <= checked


def test_precipitation_of_ecmwf_and_ncep_has_one_name_but_two_units(messages):
    found = {(m["centre"], _find(m)) for m in messages if m["shortName"] == "tp"}
    assert {(centre, p.units) for centre, p in found} >= {("ecmf", "m"), ("kwbc", "kg m**-2")}
    assert {name(p, "noaa") for _, p in found} == {"APCP"}
    assert {name(p, "canonical") for _, p in found} == {"total_precipitation"}


def test_energy_is_not_named_as_a_flux():
    """J m**-2 accumulated against W m**-2: the same name would hide a factor of the window's length."""
    fluxes = {p.noaa for p in PARAMETERS.values() if p.units == "W m**-2"}
    assert "DSWRF" in fluxes
    assert not fluxes & {p.noaa for p in PARAMETERS.values() if p.units == "J m**-2"} - {None}


def test_a_canonical_name_has_one_quantity():
    """Parameters which share a canonical name differ at most by a known scale."""
    same = [{"m", "kg m**-2"}, {"m of water equivalent", "kg m**-2"}, {"(0 - 1)", "%"}]
    units = {}
    for p in [*PARAMETERS.values(), *UNNAMED.values()]:
        if p.canonical is not None:
            units.setdefault(p.canonical, set()).add(p.units)
    for canonical, found in units.items():
        assert len(found) == 1 or found in same, (canonical, found)


def test_parameters_without_an_eccodes_name():
    snowfall = find(0, "kwbc", 0, 1, 29)
    assert [name(snowfall, c) for c in CONVENTIONS] == [None, "ASNOW", "total_snowfall_depth"]
    assert find(0, "kwbc", 0, 2, 220) == Parameter(None, "m s**-1", "MAXUVV")
    assert find(0, "ecmf", 0, 2, 220) is None  # a local number of another centre
    assert find(0, "ecmf", 0, 1, 29) == snowfall  # a WMO number means the same everywhere


def test_unmapped_is_none():
    assert find(99999999) is None
    assert find(99999999, "kwbc", 0, 1, 29) is None  # a paramId is never overruled by the numbers
    assert find(None) is None
    assert find(0, "kwbc", None, 1, 29) is None
    assert name(None, "noaa") is None


@pytest.mark.parametrize(
    "variable, param_id",
    [("2m_temperature", 167), ("t2m", 167), ("u10", 165), ("total_precipitation", 228)],
)
def test_zarr_names(variable, param_id):
    assert from_zarr_name(variable) is PARAMETERS[param_id]


@pytest.mark.parametrize("variable", ["t", "d", "unknown", ""])
def test_a_short_name_alone_does_not_identify_a_zarr_variable(variable):
    assert from_zarr_name(variable) is None
