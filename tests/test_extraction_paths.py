"""The value extraction paths (element access / full decode) and the nearest search shortcut must agree exactly."""
import random

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from gribtoarrow import GribReader, _core

AUTO, ELEMENTS, FULL = 0, 1, 2

# (file, expected packing of the first message or None)
FILES = [
    ("gep01.t00z.pgrb2a.0p50.f003", None),
    ("multi_version_multi_grids.grib", None),
    ("ecmwfaifs0h.grib", "grid_ccsds"),
    ("norway.grb", None),  # bitmap present flag
    ("missing_values.grib", None),  # GRIB1 + GRIB2 fields with 30% of the points missing (bitmap)
]


@pytest.fixture(autouse=True)
def restore_modes():
    yield
    _core._setValueExtractionMode(AUTO)
    _core._setNearestRepack(True)


def _random_locations(path, n=5000, seed=7):
    first = next(iter(GribReader(str(path)))).get_data()
    lat = pc.min_max(first["Latitudes"]).as_py()
    lon = pc.min_max(first["Longitudes"]).as_py()
    rng = random.Random(seed)
    return pa.table({
        "lat": [rng.uniform(lat["min"], lat["max"]) for _ in range(n)],
        "lon": [rng.uniform(lon["min"], lon["max"]) for _ in range(n)],
    })


def _run(path, locations, mode, repack=True):
    _core._setValueExtractionMode(mode)
    _core._setNearestRepack(repack)
    reader = GribReader(str(path)).with_locations(locations)
    return [m.get_data_with_locations() for m in reader]


def _assert_identical(a, b):
    assert len(a) == len(b)
    for ta, tb in zip(a, b):
        assert ta.schema == tb.schema
        assert ta.num_rows == tb.num_rows
        for name in ta.column_names:
            ca, cb = ta.column(name).combine_chunks(), tb.column(name).combine_chunks()
            assert ca.null_count == cb.null_count, name
            assert ca.is_null().equals(cb.is_null()), name
            if pa.types.is_floating(ca.type):
                bits = pa.int64() if ca.type.bit_width == 64 else pa.int32()
                na = ca.fill_null(0).view(bits)
                nb = cb.fill_null(0).view(bits)
                assert na.equals(nb), name  # bit identical
            else:
                assert ca.equals(cb), name


@pytest.mark.parametrize("name,packing", FILES)
def test_elements_and_full_decode_are_identical(resource, name, packing):
    path = resource / name
    locations = _random_locations(path)
    elements = _run(path, locations, ELEMENTS)
    full = _run(path, locations, FULL)
    auto = _run(path, locations, AUTO)
    assert sum(t.num_rows for t in elements) > 1000
    _assert_identical(elements, full)
    _assert_identical(auto, full)
    if packing:
        assert next(iter(GribReader(str(path)))).get_string_parameter_or_default("packingType") == packing


def test_missing_values_give_nulls_on_both_paths(resource):
    path = resource / "missing_values.grib"
    messages = list(GribReader(str(path)))
    assert [m.get_numeric_parameter_or_default("bitmapPresent") for m in messages] == [1, 1]
    locations = _random_locations(path)
    elements = _run(path, locations, ELEMENTS)
    full = _run(path, locations, FULL)
    for tables in (elements, full):
        for t in tables:
            fraction = t.column("value").null_count / t.num_rows
            assert 0.2 < fraction < 0.4
    _assert_identical(elements, full)


@pytest.mark.parametrize("name", ["gep01.t00z.pgrb2a.0p50.f003", "ecmwfaifs0h.grib", "multi_version_multi_grids.grib"])
def test_nearest_search_on_repacked_copy_is_identical(resource, name):
    path = resource / name
    locations = _random_locations(path, n=300)
    _assert_identical(_run(path, locations, FULL, repack=False), _run(path, locations, FULL, repack=True))
