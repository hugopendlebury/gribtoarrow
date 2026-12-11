"""The ecCodes parameters of ``rate=True`` (gribtoarrow._rates) and of time means and midranges (gribtoarrow._means),
checked with the ecCodes the package is built with.

tests/rate_parameters.grib2 (scripts/make_rate_fixtures.py) has one message per paramId of the mapping: each must
have the shortName, units and step type the mapping says. A newer ecCodes renaming a parameter fails here.
"""

from pathlib import Path

import pytest

from gribtoarrow import GribReader
from gribtoarrow._means import EXTREMES, MEANS
from gribtoarrow._rates import RATES

FIXTURE = Path(__file__).parent / "rate_parameters.grib2"
GEFS = Path(__file__).parent / "gep01.t00z.pgrb2a.0p50.f003"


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


@pytest.mark.parametrize("source", sorted(MEANS))
def test_each_mean_is_the_ecmwf_time_mean_of_its_variable(parameters, source):
    mean = MEANS[source]
    short_name, units, _ = parameters[source]  # (encoded as accumulated: only the name and units matter)
    assert parameters[mean.param_id] == (mean.short_name, units, "avg")


def test_the_extremes_are_the_max_and_min_of_2t(parameters):
    by_name = {name: step_type for name, _, step_type in parameters.values()}
    for high, low in EXTREMES["2t"]:
        if high == "tmax":  # NCEP: ecCodes won't encode them from a paramId; a real GEFS file has them
            gefs = {m.get_short_name(): m.step_type for m in GribReader(str(GEFS)).where(step_type=["max", "min"])}
            assert gefs == {"tmax": "max", "tmin": "min"}
            continue
        assert by_name[high] == "max" and by_name[low] == "min", (high, low)
