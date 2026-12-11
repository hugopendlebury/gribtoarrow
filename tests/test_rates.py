"""The ecCodes parameters of ``rate=True`` (gribtoarrow._rates), checked with the ecCodes the package is built with.

tests/rate_parameters.grib2 (scripts/make_rate_fixtures.py) has one message per paramId of the mapping: each must
have the shortName, units and step type the mapping says. A newer ecCodes renaming a parameter fails here.
"""

from pathlib import Path

import pytest

from gribtoarrow import GribReader
from gribtoarrow._rates import RATES

FIXTURE = Path(__file__).parent / "rate_parameters.grib2"


@pytest.fixture(scope="module")
def parameters():
    found = {}
    for message in GribReader(str(FIXTURE)):
        param_id = message.try_get_key("paramId")
        found[param_id] = (message.get_short_name(), message.units, message.step_type)
    return found


@pytest.mark.parametrize("source", sorted(RATES))
def test_each_rate_is_the_ecmwf_time_mean_of_its_accumulation(parameters, source):
    rate = RATES[source]
    assert parameters[source] == (rate.source, rate.source_units, "accum")
    assert parameters[rate.param_id] == (rate.short_name, rate.units, rate.step_type)


def test_the_factors_follow_the_units():
    for rate in RATES.values():
        water = rate.source_units in ("m", "m of water equivalent")
        assert rate.factor == (1000.0 if water else 1.0), rate
        # J m**-2 -> W m**-2, N m**-2 s -> N m**-2, kg m**-2 -> kg m**-2 s**-1, s -> a proportion
        expected = {
            "m": "kg m**-2 s**-1", "m of water equivalent": "kg m**-2 s**-1", "kg m**-2": "kg m**-2 s**-1",
            "J m**-2": "W m**-2", "N m**-2 s": "N m**-2", "s": "Proportion",
        }[rate.source_units]  # fmt: skip
        assert rate.units == expected, rate
