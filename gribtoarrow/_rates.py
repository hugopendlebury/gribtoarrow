"""The ecCodes parameters of de-accumulated rates (``rate=True``).

An accumulation over a window divided by its length is the time-mean rate over the window, which ecCodes has as a
parameter of its own: ``tp`` (m) gives ``avg_tprate`` (kg m**-2 s**-1), ``ssrd`` (J m**-2) gives ``avg_sdswrf``
(W m**-2). These are per second, and water amounts in metres become kg m**-2 (1 m of water is 1000 kg m**-2), so
``rate=True`` converts the values to the parameter's units.

The source is keyed by paramId, which fixes its units (228 is ``tp`` in m, 228228 is ``tp`` in kg m**-2, as NCEP
encodes it). Checked against ecCodes 2.41 (``tests/test_rates.py`` checks the names and units against the ecCodes
the package is built with). A variable not listed here keeps its name, in its units per hour.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Rate:
    source: str  # the source's shortName and units (documentation, and checked by the tests)
    source_units: str
    short_name: str
    param_id: int
    units: str
    factor: float  # source units per second -> the rate's units
    step_type: str = "avg"  # as ecCodes encodes the parameter


_WATER = 1000.0  # kg m**-2 per m of water

#: source paramId -> its time-mean rate
RATES: dict[int, Rate] = {
    # water, in m (ECMWF)
    228: Rate("tp", "m", "avg_tprate", 235055, "kg m**-2 s**-1", _WATER),
    142: Rate("lsp", "m", "avg_lsprate", 235029, "kg m**-2 s**-1", _WATER),
    143: Rate("cp", "m", "avg_cpr", 235030, "kg m**-2 s**-1", _WATER),
    144: Rate("sf", "m of water equivalent", "avg_tsrwe", 235031, "kg m**-2 s**-1", _WATER),
    239: Rate("csf", "m of water equivalent", "avg_csfr", 235056, "kg m**-2 s**-1", _WATER),
    240: Rate("lsf", "m of water equivalent", "avg_lssfr", 235057, "kg m**-2 s**-1", _WATER),
    45: Rate("smlt", "m of water equivalent", "avg_smr", 235024, "kg m**-2 s**-1", _WATER),
    44: Rate("es", "m of water equivalent", "avg_esrwe", 235023, "kg m**-2 s**-1", _WATER),
    182: Rate("e", "m of water equivalent", "avg_ie", 235043, "kg m**-2 s**-1", _WATER),
    228251: Rate("pev", "m", "avg_pevr", 235070, "kg m**-2 s**-1", _WATER),
    205: Rate("ro", "m", "avg_rorwe", 235048, "kg m**-2 s**-1", _WATER),
    8: Rate("sro", "m", "avg_surfror", 235020, "kg m**-2 s**-1", _WATER),
    9: Rate("ssro", "m", "avg_ssurfror", 235021, "kg m**-2 s**-1", _WATER),
    # water, in kg m**-2 (WMO / NCEP: GFS, HRRR)
    228228: Rate("tp", "kg m**-2", "avg_tprate", 235055, "kg m**-2 s**-1", 1.0),
    228143: Rate("cp", "kg m**-2", "avg_cpr", 235030, "kg m**-2 s**-1", 1.0),
    3063: Rate("acpcp", "kg m**-2", "avg_cpr", 235030, "kg m**-2 s**-1", 1.0),
    3062: Rate("lsp", "kg m**-2", "avg_lsprate", 235029, "kg m**-2 s**-1", 1.0),
    260009: Rate("ncpcp", "kg m**-2", "avg_lsprate", 235029, "kg m**-2 s**-1", 1.0),
    228144: Rate("sf", "kg m**-2", "avg_tsrwe", 235031, "kg m**-2 s**-1", 1.0),
    # energy, in J m**-2
    169: Rate("ssrd", "J m**-2", "avg_sdswrf", 235035, "W m**-2", 1.0),
    175: Rate("strd", "J m**-2", "avg_sdlwrf", 235036, "W m**-2", 1.0),
    176: Rate("ssr", "J m**-2", "avg_snswrf", 235037, "W m**-2", 1.0),
    177: Rate("str", "J m**-2", "avg_snlwrf", 235038, "W m**-2", 1.0),
    178: Rate("tsr", "J m**-2", "avg_tnswrf", 235039, "W m**-2", 1.0),
    179: Rate("ttr", "J m**-2", "avg_tnlwrf", 235040, "W m**-2", 1.0),
    146: Rate("sshf", "J m**-2", "avg_ishf", 235033, "W m**-2", 1.0),
    147: Rate("slhf", "J m**-2", "avg_slhtf", 235034, "W m**-2", 1.0),
    212: Rate("tisr", "J m**-2", "avg_tdswrf", 235053, "W m**-2", 1.0),
    228021: Rate("fdir", "J m**-2", "avg_sdirswrf", 235058, "W m**-2", 1.0),
    228022: Rate("cdir", "J m**-2", "avg_sdirswrfcs", 235059, "W m**-2", 1.0),
    228129: Rate("ssrdc", "J m**-2", "avg_sdswrfcs", 235068, "W m**-2", 1.0),
    228130: Rate("strdc", "J m**-2", "avg_sdlwrfcs", 235069, "W m**-2", 1.0),
    210: Rate("ssrc", "J m**-2", "avg_snswrfcs", 235051, "W m**-2", 1.0),
    211: Rate("strc", "J m**-2", "avg_snlwrfcs", 235052, "W m**-2", 1.0),
    208: Rate("tsrc", "J m**-2", "avg_tnswrfcs", 235049, "W m**-2", 1.0),
    209: Rate("ttrc", "J m**-2", "avg_tnlwrfcs", 235050, "W m**-2", 1.0),
    197: Rate("gwd", "J m**-2", "avg_igwd", 235047, "W m**-2", 1.0),
    145: Rate("bld", "J m**-2", "avg_ibld", 235032, "W m**-2", 1.0),
    # momentum, in N m**-2 s
    180: Rate("ewss", "N m**-2 s", "avg_iews", 235041, "N m**-2", 1.0),
    181: Rate("nsss", "N m**-2 s", "avg_inss", 235042, "N m**-2", 1.0),
    195: Rate("lgws", "N m**-2 s", "avg_iegwss", 235045, "N m**-2", 1.0),
    196: Rate("mgws", "N m**-2 s", "avg_ingwss", 235046, "N m**-2", 1.0),
    # time, in s
    189: Rate("sund", "s", "avg_sdf", 235044, "Proportion", 1.0, "accum"),  # ecCodes encodes it as accumulated
}


def of(param_id: object) -> Rate | None:
    """The time-mean rate of an accumulation with this paramId, or None."""
    if isinstance(param_id, bool) or not isinstance(param_id, (int, float)):
        return None
    return RATES.get(int(param_id))
