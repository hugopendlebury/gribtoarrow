"""`ZarrReader.where` pushed down to the coordinates: the same fields (and message_id) as filtering every field with
its Python predicate, on the fixture stores and on metadata-only synthetic stores, and fast on a huge time axis."""

import array
import datetime
import itertools
import json
import sys
import time
from pathlib import Path

import pyarrow as pa
import pytest

from gribtoarrow import _core
from gribtoarrow._zarr import ZarrReader

pytestmark = pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")

STORES = Path(__file__).parent / "data" / "zarr" / "stores"
D = datetime.datetime
H = datetime.timedelta(hours=1)
SELECTORS = ["variable", "level", "level_type", "step", "member", "valid_time", "reference_time"]
FIXTURES = [
    "era5_like_v2",
    "wb2_like_lonlat_v2",
    "pm180_v3",
    "sharded_v3",
    "curvilinear_v2",
    "packed_int16_v2",
    "hrrr_like_nested_v2",
]


# ---------------------------------------------------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------------------------------------------------


def open_fixture(stem, pushdown=True):
    kwargs = {}
    if stem == "hrrr_like_nested_v2":
        cur = json.loads((STORES / "expected" / "curvilinear_v2.json").read_text())["coords"][""]
        kwargs["coords"] = {"latitude": sum(cur["latitude"]["values"], []), "longitude": sum(cur["longitude"]["values"], [])}
    reader = ZarrReader(STORES / f"{stem}.zarr", **kwargs)
    reader._pushdown = pushdown
    return reader


def identity(reader):
    """What identifies the fields a reader yields, in order."""
    return [(f.path, f._index, f.field_id) for f in reader]


def everything(reader):
    """Every field of a reader that has no conditions."""
    return list(reader)


def case_values(reader, name):
    """Scalars, lists and slices (start inclusive, stop exclusive, at and around every value) for a selector."""
    found = {getattr(f, name) for f in everything(reader)}
    values = sorted((v for v in found if v is not None), key=lambda v: v)
    cases = [None, "no-such-thing", *values]
    if len(values) > 1:
        cases.append(list(values[:2]))
        cases.append(tuple(values[::2]))
        cases.append(set(values[-2:]))
    if values and not isinstance(values[0], str):
        for a, b in itertools.combinations([None, *values], 2):
            cases.append(slice(a, b))
        cases.append(slice(values[-1], None))
        cases.append(slice(None, values[0]))
        if isinstance(values[0], datetime.datetime):
            cases.append(slice(values[0] + H, values[-1] - H))
            cases.append(values[0].replace(tzinfo=datetime.timezone.utc))
            cases.append([values[0].replace(tzinfo=datetime.timezone.utc), "2020-01-01", None])
        else:
            cases.append(slice(values[0] - 1, values[-1] + 1))
            cases.append([float(values[0]), "500", None])
    return cases


def assert_same(make, **conditions):
    """The pushed down reader and the per field one yield identical fields for the conditions."""
    fast, slow = make(True), make(False)
    fast.where(**conditions)
    slow.where(**conditions)
    assert identity(fast) == identity(slow), conditions


# ---------------------------------------------------------------------------------------------------------------------
# the fixture stores
# ---------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("stem", FIXTURES)
@pytest.mark.parametrize("name", SELECTORS)
def test_every_selector_matches_the_per_field_filter(stem, name):
    reference = open_fixture(stem, pushdown=False)
    for wanted in case_values(reference, name):
        assert_same(lambda push: open_fixture(stem, push), **{name: wanted})


@pytest.mark.parametrize("stem", FIXTURES)
def test_combined_conditions_and_together(stem):
    fields = everything(open_fixture(stem, pushdown=False))
    for a, b in itertools.permutations(SELECTORS, 2):
        for fa in fields[:3]:
            for fb in fields[-3:]:
                conditions = {a: getattr(fa, a), b: getattr(fb, b)}
                assert_same(lambda push: open_fixture(stem, push), **conditions)


def test_where_calls_chain_like_one_call():
    window = slice(D(2020, 6, 1), D(2020, 6, 1, 6))
    one = open_fixture("era5_like_v2").where(valid_time=window, level=500)
    two = open_fixture("era5_like_v2").where(valid_time=window).where(level=500)
    assert identity(one) == identity(two)
    assert len(identity(one)) == 1


def test_slice_is_start_inclusive_and_stop_exclusive():
    window = slice(D(2020, 6, 1), D(2020, 6, 1, 6))
    got = {f.valid_time for f in open_fixture("era5_like_v2").where(variable="2m_temperature", valid_time=window)}
    assert got == {D(2020, 6, 1)}  # 06:00 is the stop: excluded, unlike sel()
    sel = {f.valid_time for f in open_fixture("era5_like_v2").sel(time=window)}
    assert sel == {D(2020, 6, 1), D(2020, 6, 1, 6)}


def test_empty_selections():
    def fresh():
        return open_fixture("era5_like_v2")

    assert list(fresh().where(level=12345)) == []
    assert list(fresh().where(valid_time=slice(D(2030, 1, 1), None))) == []
    assert list(fresh().where(valid_time=slice(D(2020, 6, 2), D(2020, 6, 1)))) == []
    assert list(fresh().where(variable="nothing")) == []
    assert list(fresh().where(level=[])) == []
    assert fresh().where(level=12345).to_table().num_rows == 0


def test_message_id_is_the_position_among_all_fields():
    fields = everything(open_fixture("era5_like_v2"))
    ids = {(f.path, f._index): f.field_id for f in fields}
    assert sorted(ids.values()) == list(range(len(fields)))
    picked = open_fixture("era5_like_v2").where(variable="temperature", level=500, valid_time=D(2020, 6, 1, 6))
    got = identity(picked)
    assert len(got) == 1
    assert all(ids[(p, i)] == n for p, i, n in got)
    table = open_fixture("era5_like_v2").where(variable="temperature", level=500).to_table()
    assert sorted(set(table.column("message_id").to_pylist())) == sorted(
        ids[(f.path, f._index)] for f in fields if f.variable == "temperature" and f.level == 500
    )


def test_init_and_lead_store_filters_pairs():
    def make(push):
        return open_fixture("pm180_v3", push)

    fields = list(make(False))
    assert len(fields) == 4
    for f in fields:
        assert_same(make, valid_time=f.valid_time)
        assert_same(make, reference_time=f.reference_time, step=f.step)
        assert_same(make, valid_time=slice(f.valid_time, None), step=[0, 6])
        assert_same(make, valid_time=slice(None, f.valid_time), reference_time=f.reference_time)
    pairs = [(f.reference_time, f.step) for f in make(True).where(valid_time=D(2026, 11, 30, 12))]
    assert pairs == [(D(2026, 11, 30, 12), 0)]
    assert [f.step for f in make(True).where(step=6)] == [6, 6]


def test_sel_composes_with_where():
    for push in (True, False):
        reader = open_fixture("era5_like_v2", push).sel(level=[250, 500]).where(level=[500, 1000], variable="temperature")
        assert {(f.variable, f.level) for f in reader} == {("temperature", 500.0)}
    a = open_fixture("era5_like_v2").sel(time=D(2020, 6, 1, 6)).where(level=1000)
    b = open_fixture("era5_like_v2", False).sel(time=D(2020, 6, 1, 6)).where(level=1000)
    assert identity(a) == identity(b)


def test_raw_keys_still_use_the_per_field_predicate():
    reader = open_fixture("era5_like_v2").where(level=500)
    reader.where(no_such_raw_key=3)
    assert list(reader) == []


def test_to_table_map_and_extract_points_use_the_selection():
    conditions = {"valid_time": slice(D(2020, 6, 1, 3), None), "level": [250, 500], "variable": "temperature"}
    fast = open_fixture("era5_like_v2").where(**conditions)
    slow = open_fixture("era5_like_v2", False).where(**conditions)
    table = fast.to_table()
    assert table.num_rows > 0
    assert table.equals(slow.to_table())
    got = list(open_fixture("era5_like_v2").where(**conditions).map(lambda f: (f.path, f._index, f.field_id)))
    assert got == identity(open_fixture("era5_like_v2", False).where(**conditions))
    points = pa.table({"lat": [10.0, -20.0], "lon": [40.0, 100.0]})
    want = open_fixture("era5_like_v2", False).with_locations(points).where(**conditions).to_table()
    assert open_fixture("era5_like_v2").extract_points(points, **conditions).equals(want)


def test_iteration_is_lazy():
    iterator = iter(open_fixture("era5_like_v2").where(level=500))
    assert next(iterator).level == 500.0


# ---------------------------------------------------------------------------------------------------------------------
# metadata-only synthetic stores
# ---------------------------------------------------------------------------------------------------------------------


def little(code, values):
    data = array.array(code, values)
    if sys.byteorder == "big":  # pragma: no cover
        data.byteswap()
    return data.tobytes()


def write_store(path, coords, variables):
    """A v2 store with uncompressed 1-D coordinate arrays (``{name: (dims, values, dtype, attrs)}``, in chunks of at
    most 441216) and data variables (``{name: dims}``) none of whose chunks exist."""
    meta = {".zgroup": {"zarr_format": 2}, ".zattrs": {}}
    shapes = {}
    path.mkdir(parents=True)
    codes = {"<i8": "q", "<f8": "d"}
    for name, (dims, values, dtype, attrs) in coords.items():
        shapes[name] = len(values)
        chunk = min(len(values), 441216)
        meta[f"{name}/.zarray"] = {
            "shape": [len(values)], "chunks": [chunk], "dtype": dtype, "fill_value": None, "order": "C",
            "filters": None, "dimension_separator": ".", "compressor": None, "zarr_format": 2,
        }  # fmt: skip
        meta[f"{name}/.zattrs"] = {**attrs, "_ARRAY_DIMENSIONS": dims}
        (path / name).mkdir()
        for n, start in enumerate(range(0, len(values), chunk)):
            (path / name / str(n)).write_bytes(little(codes[dtype], values[start : start + chunk]))
    for name, dims in variables.items():
        shape = [shapes[d] for d in dims]
        meta[f"{name}/.zarray"] = {
            "shape": shape, "chunks": [1, *shape[1:]], "dtype": "<f4", "fill_value": "NaN", "order": "C",
            "filters": None, "dimension_separator": ".", "compressor": None, "zarr_format": 2,
        }  # fmt: skip
        meta[f"{name}/.zattrs"] = {"units": "K", "_ARRAY_DIMENSIONS": dims}
    (path / ".zmetadata").write_text(json.dumps({"metadata": meta, "zarr_consolidated_format": 1}))
    (path / ".zgroup").write_text(json.dumps({"zarr_format": 2}))
    return path


LATLON = {
    "latitude": (["latitude"], [10.0, 20.0, 30.0], "<f8", {"units": "degrees_north"}),
    "longitude": (["longitude"], [0.0, 5.0, 10.0, 15.0], "<f8", {"units": "degrees_east"}),
}
SPATIAL = ["latitude", "longitude"]


def hours_since_1900(start, n, step=1):
    return [int((start - D(1900, 1, 1)) / H) + step * i for i in range(n)]


def rich_store(tmp_path, shuffled_time=False):
    times = hours_since_1900(D(2020, 1, 1), 6, 6)
    if shuffled_time:
        times = [times[i] for i in (3, 0, 5, 1, 4, 2)]
    return write_store(
        tmp_path / "rich.zarr",
        {
            "time": (["time"], times, "<i8", {"units": "hours since 1900-01-01"}),
            "member": (["member"], [0, 1, 2], "<i8", {}),
            "level": (["level"], [500, 850, 250, 1000], "<i8", {"units": "hPa"}),
            **LATLON,
        },
        {
            "t": ["time", "member", "level", *SPATIAL],
            "u": ["level", "time", *SPATIAL],
            "v": ["member", "time", *SPATIAL],
            "w": ["time", *SPATIAL],
        },
    )


def open_synthetic(path, push=True):
    reader = ZarrReader(path)
    reader._pushdown = push
    return reader


@pytest.mark.parametrize("shuffled", [False, True])
@pytest.mark.parametrize("name", SELECTORS)
def test_rich_store_matches_per_field_filter(tmp_path, shuffled, name):
    path = rich_store(tmp_path, shuffled_time=shuffled)
    reference = open_synthetic(path, False)
    assert len(list(reference)) == 6 * 3 * 4 + 4 * 6 + 3 * 6 + 6

    def make(push):
        return open_synthetic(path, push)

    for wanted in case_values(reference, name):
        assert_same(make, **{name: wanted})
    # two or three conditions at once, on dimensions in either order
    for wanted in case_values(reference, "valid_time")[:12]:
        assert_same(make, valid_time=wanted, level=[500, 1000])
        assert_same(make, valid_time=wanted, member=1, variable=["t", "v"])


def test_rich_store_with_sel_and_where(tmp_path):
    path = rich_store(tmp_path)
    window = slice(D(2020, 1, 1, 6), D(2020, 1, 2))
    a = open_synthetic(path).sel(level=slice(250, 850), member=[0, 2]).where(valid_time=window)
    b = open_synthetic(path, False).sel(level=slice(250, 850), member=[0, 2]).where(valid_time=window)
    assert identity(a) == identity(b)
    assert len(identity(a)) > 0


def forecast_store(tmp_path, with_member, with_valid):
    inits = hours_since_1900(D(2026, 1, 1), 4, 12)
    coords = {
        "init_time": (["init_time"], inits, "<i8", {"units": "hours since 1900-01-01"}),
        "lead_time": (["lead_time"], [0, 6, 12, 18, 24], "<i8", {"units": "hours"}),
        "member": (["member"], [0, 1], "<i8", {}),
        **LATLON,
    }
    dims = ["init_time", *(["member"] if with_member else []), "lead_time", *SPATIAL]
    path = write_store(tmp_path / "fc.zarr", coords, {"t": dims})
    if with_valid:  # a 2-D coordinate (init_time, lead_time), written as one chunk by hand
        valid = [i + lead for i in inits for lead in (0, 6, 12, 18, 24)]
        meta = json.loads((path / ".zmetadata").read_text())
        meta["metadata"]["valid_time/.zarray"] = {
            "shape": [4, 5], "chunks": [4, 5], "dtype": "<i8", "fill_value": None, "order": "C",
            "filters": None, "dimension_separator": ".", "compressor": None, "zarr_format": 2,
        }  # fmt: skip
        meta["metadata"]["valid_time/.zattrs"] = {
            "units": "hours since 1900-01-01",
            "_ARRAY_DIMENSIONS": ["init_time", "lead_time"],
        }
        (path / ".zmetadata").write_text(json.dumps(meta))
        (path / "valid_time").mkdir()
        (path / "valid_time" / "0.0").write_bytes(little("q", valid))
    return path


@pytest.mark.parametrize(("with_member", "with_valid"), [(False, False), (True, False), (False, True), (True, True)])
@pytest.mark.parametrize("name", ["valid_time", "reference_time", "step", "member"])
def test_forecast_store_pairs(tmp_path, with_member, with_valid, name):
    path = forecast_store(tmp_path, with_member, with_valid)
    reference = open_synthetic(path, False)
    assert len(list(reference)) == 4 * 5 * (2 if with_member else 1)

    def make(push):
        return open_synthetic(path, push)

    for wanted in case_values(reference, name):
        assert_same(make, **{name: wanted})
        assert_same(make, **{name: wanted, "step": [6, 12, 99]})
    assert_same(
        make,
        valid_time=slice(D(2026, 1, 1, 12), D(2026, 1, 2, 6)),
        reference_time=D(2026, 1, 1, 12),
    )


# ---------------------------------------------------------------------------------------------------------------------
# a huge time axis
# ---------------------------------------------------------------------------------------------------------------------

HOURS = 1_323_648  # ARCO-ERA5: hourly values
LEVELS = [1, 2, 3, 5, 7, 10, 20, 30, 50, 70, 100, 125, 150, 175, 200, 225, 250, 300, 350, 400, 450, 500, 550, 600, 650]
LEVELS += [700, 750, 775, 800, 825, 850, 875, 900, 925, 950, 975, 1000]


def test_where_on_1_3_million_hours_is_instant(tmp_path):
    start = D(1940, 1, 1)
    path = write_store(
        tmp_path / "big.zarr",
        {
            "time": (
                ["time"],
                hours_since_1900(start, HOURS),
                "<i8",
                {"units": "hours since 1900-01-01", "calendar": "proleptic_gregorian"},
            ),
            "level": (["level"], LEVELS, "<i8", {"units": "millibars"}),
            **LATLON,
        },
        {"temperature": ["time", "level", *SPATIAL]},
    )
    assert len(LEVELS) == 37
    started = time.perf_counter()
    reader = ZarrReader(path)
    opened = time.perf_counter() - started
    when = D(2020, 1, 1, 0)
    started = time.perf_counter()
    fields = list(reader.where(valid_time=slice(when, when + 3 * H), level=500))
    took = time.perf_counter() - started
    print(f"open {opened:.2f} s, where + enumeration {took * 1000:.1f} ms")
    assert [f.valid_time for f in fields] == [when, when + H, when + 2 * H]
    assert all(f.level == 500.0 for f in fields)
    assert took < 2.0
    # message_id is the position among 1323648 x 37 fields, computed from the indexes
    base = int((when - start) / H)
    assert [f.field_id for f in fields] == [(base + i) * 37 + LEVELS.index(500) for i in range(3)]
    # other selectors on the huge axis
    started = time.perf_counter()
    assert len(list(ZarrReader(path).where(valid_time=when, level=[500, 850]))) == 2
    window = slice(when, when + 2 * H)
    assert len(list(ZarrReader(path).where(reference_time=None, valid_time=window, level=slice(900, None)))) == 2 * 5
    assert len(list(ZarrReader(path).sel(time=window).where(level=1000, valid_time=slice(when + H, None)))) == 2
    assert time.perf_counter() - started < 10.0


def test_selectors_are_really_pushed_down(tmp_path):
    reader = open_fixture("pm180_v3").where(valid_time=D(2026, 11, 30, 12), step=6, reference_time=None)
    assert reader._predicates == []
    assert all(v is not None for plan in reader._pushed for v in plan.values())
    reader = open_synthetic(forecast_store(tmp_path, False, False)).where(valid_time=slice(D(2026, 1, 1), None))
    assert reader._predicates == []
    # the lead and init times are not adjacent dimensions here: the per field predicate takes over for valid_time
    reader = open_synthetic(forecast_store(tmp_path / "m", True, False)).where(valid_time=slice(D(2026, 1, 1), None))
    assert len(reader._predicates) == 1
