"""Time windows of statistical fields (#23): ``start_step`` / ``step_type`` on fields, the ``startStep`` column of
the tables and ``where`` on both."""

import json
import shutil
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from gribtoarrow import GribReader, ZarrReader, _core

TESTS = Path(__file__).resolve().parent
GEFS = TESTS / "gep01.t00z.pgrb2a.0p50.f003"
NORWAY = TESTS / "norway.grb"
ERA5 = TESTS / "data" / "zarr" / "stores" / "era5_like_v2.zarr"

needs_zarr = pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")


def test_gefs_windows():
    # every statistical field of the GEFS f003 file covers the first 3 hours
    seen = {}
    for field in GribReader(GEFS):
        seen.setdefault(field.step_type, set()).add((field.variable, field.start_step, field.step))
        assert field.get_step_range() == ("0-3" if field.step_type != "instant" else str(field.step))
    assert ("tp", 0, 3) in seen["accum"]
    assert ("tmax", 0, 3) in seen["max"]
    assert ("tmin", 0, 3) in seen["min"]
    assert ("tcc", 0, 3) in seen["avg"]
    assert all(start == step for _, start, step in seen["instant"])


def test_instant_start_step_is_the_step():
    field = next(iter(GribReader(NORWAY)))
    assert field.step_type == "instant"
    assert field.start_step == field.step
    assert field.getStepRange() == str(field.step)


def test_where_step_type_and_start_step():
    accum = [f.variable for f in GribReader(GEFS).where(step_type="accum")]
    assert accum == ["tp"]
    extremes = sorted(f.variable for f in GribReader(GEFS).where(step_type=["max", "min"]))
    assert extremes == ["tmax", "tmin"]
    windowed = list(GribReader(GEFS).where(start_step=0, step_type="avg"))
    assert windowed and all(f.step_type == "avg" for f in windowed)
    assert not list(GribReader(GEFS).where(start_step=slice(1, None), step_type="accum"))


def test_start_step_column():
    table = GribReader(GEFS).where(variable=["tp", "t"]).to_table()
    names = table.column_names
    assert names[names.index("step") + 1] == "startStep"
    by_variable = {
        row["shortName"]: (row["startStep"], row["step"])
        for row in table.select(["shortName", "startStep", "step"]).to_pylist()
    }
    assert by_variable["tp"] == (0, 3)
    assert by_variable["t"] == (3, 3)


@pytest.mark.parametrize("layout", ["long", "normalized"])
def test_start_step_in_parquet(tmp_path, layout):
    out = tmp_path / "out"
    GribReader(GEFS).where(variable="tp").to_parquet(out, layout=layout)
    # the value files only (not the grid/ and grids/ side tables), sorted: rglob's order differs between systems
    files = sorted(p for p in out.rglob("*.parquet") if not {"grid", "grids"} & set(p.relative_to(out).parts))
    table = pq.read_table(files[0])
    assert set(table["startStep"].to_pylist()) == {0}
    assert set(table["step"].to_pylist()) == {3}


@needs_zarr
@pytest.mark.parametrize(
    ("attrs", "step_type"),
    [
        ({"cell_methods": "time: sum"}, "accum"),
        ({"cell_methods": "area: mean time: maximum"}, "max"),
        ({"cell_methods": "time: mean"}, "avg"),
        ({"GRIB_stepType": "min", "cell_methods": "time: mean"}, "min"),
        ({}, None),
    ],
)
def test_zarr_step_type(tmp_path, attrs, step_type):
    store = tmp_path / "windows.zarr"
    shutil.copytree(ERA5, store)
    zattrs = store / "2m_temperature" / ".zattrs"
    zattrs.write_text(json.dumps({**json.loads(zattrs.read_text()), **attrs}))
    (store / ".zmetadata").unlink()
    fields = [f for f in ZarrReader(store) if f.variable == "2m_temperature"]
    assert fields and all(f.step_type == step_type for f in fields)
    # without a stored window start, only an instantaneous (or unknown) field has one: its step
    for f in fields:
        assert f.start_step == (f.step if step_type in (None, "instant") else None)
    selected = list(ZarrReader(store).where(step_type=step_type)) if step_type else []
    assert len(selected) == (len(fields) if step_type else 0)


@needs_zarr
def test_zarr_start_step_attribute(tmp_path):
    store = tmp_path / "windows.zarr"
    shutil.copytree(ERA5, store)
    zattrs = store / "2m_temperature" / ".zattrs"
    zattrs.write_text(json.dumps({**json.loads(zattrs.read_text()), "GRIB_stepType": "accum", "GRIB_startStep": 6}))
    (store / ".zmetadata").unlink()
    table = ZarrReader(store).where(variable="2m_temperature").to_table()
    assert set(table["startStep"].to_pylist()) == {6}


# ---------------------------------------------------------------------------------------------------------------------
# De-accumulation, time means and extremes over the fixtures of scripts/make_window_fixtures.py

import datetime  # noqa: E402

import pyarrow as pa  # noqa: E402
import pyarrow.compute as pc  # noqa: E402

import gribtoarrow  # noqa: E402
from gribtoarrow import (  # noqa: E402
    DerivedField,
    averaged,
    combined_extremes,
    deaccumulate,
    deaccumulate_fields,
    deaccumulated,
    degree_days,
    time_degree_days,
    time_degree_days_fields,
    time_extremes,
    time_extremes_fields,
    time_mean,
    time_mean_fields,
)

ECMWF = TESTS / "windows_ecmwf_tp.grib2"
GFS = {step: TESTS / f"windows_gfs_f{step:03d}.grib2" for step in (3, 6, 9, 12)}
GFS_06Z = TESTS / "windows_gfs_06z_f009.grib2"
HRRR = TESTS / "windows_hrrr.grib2"
INSTANT = TESTS / "windows_instant_totals.grib2"
POINTS = 20
RUN = datetime.datetime(2026, 1, 1)


# the series the fixtures were written from (see the script)
def amount(t, p):
    return ((3 * t + 5 * p) % 7) / 2


def accum(a, b, scale=1.0):
    return [sum(amount(t, p) for t in range(a + 1, b + 1)) * scale for p in range(POINTS)]


def avg(a, b):
    return [sum((10 * t + p) % 100 for t in range(a + 1, b + 1)) / (b - a) for p in range(POINTS)]


def maximum(a, b):
    return [max(270.0 + ((3 * t + p) % 11) for t in range(a + 1, b + 1)) for p in range(POINTS)]


def assert_close(actual, expected, tol=1e-5):
    assert len(actual) == len(expected)
    for x, y in zip(actual, expected):
        assert x is not None and abs(x - y) <= tol * max(1.0, abs(y)), (actual, expected)


def windows(table, variable=None):
    """{(start, end): values in point order} of a result."""
    out = {}
    for row in table.to_pylist():
        if variable is None or row["shortName"] == variable:
            out.setdefault((row["startStep"], row["step"]), []).append(row["Values"])
    return out


@pytest.fixture
def gfs_dir(tmp_path):
    """The GFS files alone in a directory (the tests directory holds other runs and models on the same grid)."""
    for step, path in GFS.items():
        shutil.copy(path, tmp_path / path.name)
    return tmp_path


def gfs_files_in_tests(*steps):
    return [str(GFS[s]) for s in steps]


def gfs_files(folder, *steps):
    return [str(folder / GFS[s].name) for s in steps]


# -- the reader: derived fields next to the messages


def test_derived_fields_follow_the_message_their_window_ends_on():
    fields = list(GribReader(ECMWF).with_derived(deaccumulated("tp")))
    seen = [(isinstance(f, DerivedField), f.variable, f.start_step, f.step) for f in fields]
    # the file is in a shuffled step order: each window comes right after the run total it ends on
    for i, (derived, _, start, step) in enumerate(seen):
        if derived:
            assert seen[i - 1][3] == step and not seen[i - 1][0]
            assert start == step - 1
    # 0-1 is a field of the file: it is not yielded twice
    assert sum(d for d, *_ in seen) == 11
    assert len(fields) == 13 + 11
    for f in fields:
        if isinstance(f, DerivedField):
            assert f.derived and f.step_type == "accum" and f.units == "m"
            assert f.valid_time == RUN + datetime.timedelta(hours=f.step)
            assert_close(f.get_data()["Values"].to_pylist(), accum(f.start_step, f.step, 1e-3), tol=1e-6)


def test_original_drop_and_the_derived_column():
    table = GribReader(ECMWF).with_derived(deaccumulated("tp"), original="drop").to_table()
    assert table.column_names[table.column_names.index("datetime") + 1] == "derived"
    found = windows(table, "tp")
    assert sorted(found) == [(t - 1, t) for t in range(1, 13)]
    for (a, b), values in found.items():
        assert_close(values, accum(a, b, 1e-3), tol=1e-6)
    # other variables are left alone
    other = table.filter(pa.compute.equal(table["shortName"], "2t"))
    assert other.num_rows == POINTS and not any(other["derived"].to_pylist())
    derived = table.filter(table["derived"])
    assert derived["message_id"].null_count == derived.num_rows
    retained = GribReader(ECMWF).with_derived(deaccumulated("tp")).to_table()
    assert retained.num_rows == table.num_rows + 11 * POINTS


def test_where_selects_derived_fields_too():
    reader = GribReader(ECMWF).with_derived(deaccumulated("tp"), original="drop").where(step=[6, 7])
    fields = list(reader)
    assert [(f.start_step, f.step) for f in fields] == [(5, 6), (6, 7)] or sorted(
        (f.start_step, f.step) for f in fields
    ) == [(5, 6), (6, 7)]


@pytest.mark.parametrize("interval", [2, 3, 6])
def test_intervals_telescope(interval):
    reader = GribReader(ECMWF).with_derived(deaccumulated("tp", interval=interval), original="drop")
    fields = list(reader)
    found = windows(pa.concat_tables([reader._field_table(f, False) for f in fields]), "tp")
    assert sorted(found) == [(t, t + interval) for t in range(0, 12, interval)]
    for (a, b), values in found.items():
        assert_close(values, accum(a, b, 1e-3), tol=1e-6)
    # A(0-b) - A(0-a): the end field and one more per window, however many steps it spans
    windows_count = 12 // interval
    assert fields[-1]._state.decoded == 2 * windows_count - 1


def test_nothing_is_held_between_fields():
    reader = GribReader(ECMWF).with_derived(deaccumulated("tp"), original="drop")
    field = None
    for field in reader:
        if isinstance(field, DerivedField):
            assert not any(isinstance(getattr(field, name), pa.Table) for name in field.__slots__)
            field.get_data()
    # each hourly window decodes its end field and the one before (the first is the field itself)
    assert isinstance(field, DerivedField) and field._state.decoded == 12 + 11


def test_a_finished_reader_is_freed_without_the_garbage_collector(gfs_dir):
    # the derived state refers to the reader and to the readers of other files: no cycle may keep them alive
    # (with one file per step, a few cycles waiting for the collector held gigabytes of 0.1 degree grids)
    import gc
    import weakref

    gc.disable()
    try:
        reader = GribReader(gfs_dir / GFS[12].name).with_derived(deaccumulated("tp"), original="drop")
        fields = list(reader)
        assert fields and all(isinstance(f, DerivedField) for f in fields if f.variable == "tp")
        siblings = [weakref.ref(r) for r in fields[0]._state._readers.values()]
        ref = weakref.ref(reader)
        fields[0].get_data()  # a field yielded keeps what it decodes from alive
        del reader
        assert ref() is not None
        del fields
        assert ref() is None and all(s() is None for s in siblings)
    finally:
        gc.enable()


def test_map_decodes_derived_fields_in_parallel():
    reader = GribReader(ECMWF).with_derived(deaccumulated("tp"), original="drop")
    sums = list(reader.map(lambda f: (f.start_step, f.step, sum(f.get_data()["Values"].to_pylist())), max_workers=4))
    expected = {(a, b): sum(accum(a, b, 1e-3)) for a, b in ((t - 1, t) for t in range(1, 13))}
    for start, step, total in sums:
        if (start, step) in expected:
            assert abs(total - expected[(start, step)]) < 1e-5


def test_rate_is_the_ecmwf_time_mean_rate():
    # tp in m over a 3 h window -> avg_tprate (235055) in kg m**-2 s**-1: x 1000 / (3 x 3600)
    reader = GribReader(ECMWF).with_derived(deaccumulated("tp", interval=3, rate=True), original="drop")
    table = reader.to_table()
    table = table.filter(table["derived"])  # (the file's 2t is kept)
    found = windows(table, "avg_tprate")
    assert sorted(found) == [(0, 3), (3, 6), (6, 9), (9, 12)]
    for (a, b), values in found.items():
        assert_close(values, [v * 1000 / (3 * 3600) for v in accum(a, b, 1e-3)], tol=1e-9)
    assert set(table["parameterId"].to_pylist()) == {235055}
    field = next(f for f in GribReader(ECMWF).with_derived(deaccumulated("tp", rate=True)) if isinstance(f, DerivedField))
    assert (field.variable, field.units) == ("avg_tprate", "kg m**-2 s**-1")
    assert [field.try_get_key(k) for k in ("shortName", "paramId", "units", "stepType")] == [
        "avg_tprate", 235055, "kg m**-2 s**-1", "avg",
    ]
    assert field.step_type == "avg"
    assert field.try_get_key("stepRange") == f"{field.start_step}-{field.step}"
    # the same from the table and Parquet functions
    assert _rows(deaccumulate(GribReader(ECMWF), "tp", interval=3, rate=True)) == _rows(table.drop_columns(["derived"]))


def test_rate_of_a_gfs_accumulation_in_kg_per_m2():
    # NCEP tp is 228228 in kg m**-2: avg_tprate is per second, with no change of mass units
    table = deaccumulate(gfs_files_in_tests(3, 6), "tp", rate=True)
    assert set(table["shortName"].to_pylist()) == {"avg_tprate"} and set(table["parameterId"].to_pylist()) == {235055}
    found = windows(table, "avg_tprate")
    assert_close(found[(3, 6)], [v / (3 * 3600) for v in accum(3, 6)], tol=1e-9)


def test_rate_of_an_unknown_accumulation_is_per_hour_and_keeps_its_name():
    table = GribReader(ECMWF).to_table()
    unknown = table.set_column(
        table.column_names.index("parameterId"), "parameterId", pa.repeat(pa.scalar(999, pa.int32()), table.num_rows)
    )
    result = deaccumulate(unknown, "tp", interval=3, rate=True)
    assert set(result["shortName"].to_pylist()) == {"tp"} and set(result["parameterId"].to_pylist()) == {999}
    assert_close(windows(result)[(3, 6)], [v / 3 for v in accum(3, 6, 1e-3)], tol=1e-9)


def test_rate_names_can_be_overridden():
    reader = GribReader(ECMWF).with_derived(
        deaccumulated("tp", interval=3, rate=True, short_name="tprate_mm", param_id=1, units="mm s**-1"),
        original="drop",
    )
    field = next(f for f in reader if isinstance(f, DerivedField))
    assert (field.variable, field.units, field.try_get_key("paramId")) == ("tprate_mm", "mm s**-1", 1)
    table = reader.to_table()
    table = table.filter(table["derived"])
    assert set(table["shortName"].to_pylist()) == {"tprate_mm"} and set(table["parameterId"].to_pylist()) == {1}
    # the values are still those of avg_tprate (kg m**-2 s**-1 is mm s**-1)
    assert_close(windows(table, "tprate_mm")[(0, 3)], [v * 1000 / (3 * 3600) for v in accum(0, 3, 1e-3)], tol=1e-9)


def test_cumulative_round_trip():
    hourly = deaccumulate(GribReader(ECMWF), "tp")
    totals = deaccumulate(hourly, "tp", cumulative=True)
    found = windows(totals)
    assert sorted(found) == [(0, b) for b in range(1, 13)]
    for (a, b), values in found.items():
        assert_close(values, accum(a, b, 1e-3), tol=1e-6)


# -- one file per step: the other files of the run are searched


def test_a_file_finds_the_previous_bucket_in_its_directory(gfs_dir):
    shutil.copy(GFS_06Z, gfs_dir / GFS_06Z.name)  # the next run's f009: ignored
    (gfs_dir / "notes.txt").write_text("not GRIB")
    fields = list(GribReader(gfs_dir / GFS[12].name).with_derived(deaccumulated("tp"), original="drop"))
    tp = [f for f in fields if f.variable == "tp"]
    assert [(f.start_step, f.step) for f in tp] == [(9, 12)]
    assert_close(tp[0].get_data()["Values"].to_pylist(), accum(9, 12))
    # this file only: the 6-12 bucket is all it can give
    alone = [f for f in GribReader(gfs_dir / GFS[12].name).with_derived(deaccumulated("tp"), original="drop", search="file") if f.variable == "tp"]
    assert [(f.start_step, f.step) for f in alone] == [(6, 12)]


def test_gfs_buckets_across_files_in_any_order(gfs_dir):
    found = windows(deaccumulate(gfs_files(gfs_dir, 12, 3, 9, 6)))
    assert sorted(found) == [(0, 3), (3, 6), (6, 9), (9, 12)]
    for (a, b), values in found.items():
        assert_close(values, accum(a, b))
    totals = windows(deaccumulate(gfs_files(gfs_dir, 3, 6, 9, 12), "tp", cumulative=True))
    for (a, b), values in totals.items():
        assert a == 0
        assert_close(values, accum(0, b))


def test_gfs_time_mean(gfs_dir):
    found = windows(time_mean(gfs_files(gfs_dir, 3, 6, 9, 12)))
    assert sorted(found) == [(0, 3), (3, 6), (6, 9), (9, 12)]
    for (a, b), values in found.items():
        assert_close(values, avg(a, b))
    six = windows(time_mean(gfs_files(gfs_dir, 3, 6, 9, 12), "tcc", interval=6))
    assert_close(six[(6, 12)], avg(6, 12))
    reader = GribReader(gfs_dir / GFS[12].name).with_derived(averaged("tcc"), original="drop")
    assert [(f.start_step, f.step) for f in reader if f.variable == "tcc"] == [(9, 12)]


def test_gfs_extremes_combine_but_do_not_split(gfs_dir):
    found = windows(time_extremes(gfs_files(gfs_dir, 3, 6, 9, 12), interval=6))
    assert sorted(found) == [(0, 6), (6, 12)]
    for (a, b), values in found.items():
        assert_close(values, maximum(a, b))
    whole = windows(time_extremes(gfs_files(gfs_dir, 3, 6, 9, 12), "tmax", cumulative=True))
    assert_close(whole[(0, 12)], maximum(0, 12))
    with pytest.raises(ValueError, match="3-6"):
        time_extremes(gfs_files(gfs_dir, 3, 6, 9, 12), interval=3)
    kept = windows(time_extremes(gfs_files(gfs_dir, 3, 6, 9, 12), interval=3, on_gap="skip"))
    assert sorted(kept) == [(0, 3), (6, 9)]
    with pytest.raises(ValueError, match="can't be split"):
        combined_extremes("tmax")


def test_hrrr_prefers_the_hourly_fields():
    result = deaccumulate(HRRR, search="file")
    found = windows(result)
    assert sorted(found) == [(0, 1), (1, 2), (2, 3)]
    for (a, b), values in found.items():
        assert_close(values, accum(a, b))
    retained = [f for f in GribReader(HRRR).with_derived(deaccumulated("tp"), search="file") if isinstance(f, DerivedField)]
    assert retained == []  # every hourly window is a field of the file
    totals = windows(deaccumulate(HRRR, cumulative=True, search="file"))
    assert_close(totals[(0, 3)], accum(0, 3))


@pytest.mark.parametrize("on_gap", ["raise", "null", "skip"])
def test_a_missing_step_is_never_differenced_across(gfs_dir, on_gap):
    (gfs_dir / GFS[6].name).unlink()  # 3-6 can't be known
    files = gfs_files(gfs_dir, 3, 9, 12)
    if on_gap == "raise":
        with pytest.raises(ValueError, match="3-6"):
            deaccumulate(files, "tp")
        return
    found = windows(deaccumulate(files, "tp", on_gap=on_gap))
    if on_gap == "skip":
        assert sorted(found) == [(0, 3), (6, 9), (9, 12)]
    else:
        assert sorted(found) == [(0, 3), (3, 6), (6, 9), (9, 12)]
        assert found[(3, 6)] == [None] * POINTS
    assert_close(found[(9, 12)], accum(9, 12))
    totals = windows(deaccumulate(files, "tp", cumulative=True, on_gap=on_gap))
    assert_close(totals[(0, 3)], accum(0, 3))
    if on_gap == "null":
        assert sorted(totals) == [(0, 3), (0, 9), (0, 12)]
        assert totals[(0, 12)] == [None] * POINTS
    else:
        assert sorted(totals) == [(0, 3)]


def test_locations_are_replayed_on_the_other_files(gfs_dir):
    locations = pa.table({"lat": [59.0, 58.0], "lon": [1.0, 2.0]})
    reader = GribReader(gfs_dir / GFS[12].name).with_locations(locations)
    table = reader.with_derived(deaccumulated("tp"), original="drop").to_table()
    tp = table.filter(pa.compute.equal(table["shortName"], "tp"))
    assert tp.num_rows == 2
    whole = windows(deaccumulate(gfs_files(gfs_dir, 9, 12), "tp"))[(9, 12)]
    # (59N, 1E) and (58N, 2E) are points 6 and 12 of the 5 x 4 grid
    assert_close(tp["value"].to_pylist(), [whole[6], whole[12]])


# -- tables


def test_table_source_matches_the_readers(gfs_dir):
    table = pa.concat_tables([GribReader(path).to_table() for path in gfs_files(gfs_dir, 6, 3, 12, 9)])
    from_table = deaccumulate(table, "tp")
    from_readers = deaccumulate(gfs_files(gfs_dir, 3, 6, 9, 12), "tp")
    assert windows(from_table) == windows(from_readers)
    with pytest.raises(ValueError, match="variable="):
        deaccumulate(table)
    with pytest.raises(ValueError, match="startStep"):
        deaccumulate(table.drop_columns(["startStep"]), "tp")


def test_clip_negative():
    def field(start, end, values, name="tp"):
        n = len(values)
        return pa.table(
            {
                "message_id": [end] * n,
                "shortName": [name] * n,
                "step": [end] * n,
                "startStep": [start] * n,
                "datetime": [RUN + datetime.timedelta(hours=end)] * n,
                "Latitudes": [1.0, 2.0],
                "Longitudes": [3.0, 4.0],
                "Values": values,
            }
        )

    for name, clip, expected in (
        ("tp", "auto", [0.0, 0.1]),
        ("tp", False, [-1e-7, 0.1]),
        ("slhf", "auto", [-1e-7, 0.1]),
        ("slhf", True, [0.0, 0.1]),
    ):
        table = pa.concat_tables([field(0, 1, [1.0, 0.5], name), field(0, 2, [1.0 - 1e-7, 0.6], name)])
        found = windows(deaccumulate(table, name, clip_negative=clip))
        assert_close(found[(1, 2)], expected, tol=1e-9)


def test_run_totals_labelled_instantaneous():
    with pytest.raises(ValueError, match="no accum window"):
        deaccumulate(INSTANT, "tp", search="file")
    found = windows(deaccumulate(INSTANT, "tp", step_type="instant", search="file"))
    assert sorted(found) == [(0, 1), (1, 2), (2, 3)]
    for (a, b), values in found.items():
        assert_close(values, accum(a, b))


def test_the_reader_is_left_as_it_was():
    reader = GribReader(ECMWF)
    deaccumulate(reader, "tp")
    assert reader._derived is None
    assert len(list(reader)) == 13


def test_errors(gfs_dir):
    with pytest.raises(ValueError, match="ambiguous"):
        GribReader(gfs_dir / GFS[6].name).to_table() and list(
            GribReader(gfs_dir / GFS[6].name).with_derived(
                deaccumulated("tp"), search=[str(gfs_dir / GFS[3].name), str(GFS[3])]
            )
        )
    with pytest.raises(ValueError, match="no accum window"):
        deaccumulate(GribReader(ECMWF), "2t")
    with pytest.raises(ValueError, match="interval"):
        deaccumulated("tp", interval=0)
    with pytest.raises(ValueError, match="on_gap"):
        deaccumulated("tp", on_gap="ignore")
    with pytest.raises(ValueError, match="original"):
        GribReader(ECMWF).with_derived(deaccumulated("tp"), original="keep")
    with pytest.raises(TypeError):
        GribReader(ECMWF).with_derived("tp")
    with pytest.raises(TypeError):
        deaccumulate(42)
    assert gribtoarrow.deaccumulate is deaccumulate


# -- Zarr: the partner is the same array at another lead time

PM180 = TESTS / "data" / "zarr" / "stores" / "pm180_v3.zarr"


@needs_zarr
@pytest.mark.parametrize(("window", "start"), [("since_start", 0), ("per_step", 0), ("buckets:3", 3)])
def test_zarr_windows(window, start):
    raw = {(f.reference_time, f.step): f.get_data()["Values"].to_pylist() for f in ZarrReader(PM180)}
    reader = ZarrReader(PM180).with_derived(deaccumulated("temperature_2m", window=window), original="drop")
    fields = list(reader)
    assert fields and all(isinstance(f, DerivedField) for f in fields)
    # the store has lead times 0 and 6 of two runs: from 0 (or the bucket start) to 6, the step 6 field is the amount
    assert sorted((f.reference_time, f.start_step, f.step) for f in fields) == sorted(
        (run, start, 6) for run, step in raw if step == 6
    )
    for f in fields:
        assert f.get_data()["Values"].to_pylist() == raw[(f.reference_time, 6)]
    table = reader.to_table()
    assert set(table["startStep"].to_pylist()) == {start} and all(table["derived"].to_pylist())


@needs_zarr
def test_zarr_windows_which_cant_be_split_are_gaps():
    # lead times 0 and 6 only: 3 hour windows can't be made from one 0-6 window
    with pytest.raises(ValueError, match="3-6"):
        list(ZarrReader(PM180).with_derived(deaccumulated("temperature_2m", window="per_step", interval=3)))
    fields = list(
        ZarrReader(PM180).with_derived(
            deaccumulated("temperature_2m", window="per_step", interval=3, on_gap="null"), original="drop"
        )
    )
    assert {(f.start_step, f.step) for f in fields} == {(3, 6)}
    assert all(v is None for f in fields for v in f.get_data()["Values"].to_pylist())


@needs_zarr
def test_zarr_without_window_metadata():
    # nothing says the variable is accumulated: it is not selected unless window= says how it accumulates
    assert all(not isinstance(f, DerivedField) for f in ZarrReader(PM180).with_derived(deaccumulated("temperature_2m")))
    with pytest.raises(ValueError, match="no accum window"):
        deaccumulate(ZarrReader(PM180), "temperature_2m")



def test_run_totals_next_to_buckets(gfs_dir):
    # GFS 0.25 files hold both 6-12 and 0-12. Without f006 (the end of the first bucket) the run totals give 3-9,
    # which overlaps the 6-9 bucket: the series is cut into the finest windows derivable, never "ambiguous"
    def tp(step):
        return GribReader(gfs_dir / GFS[step].name).where(variable="tp").to_table()

    def as_total(table, end, message_id):
        n = table.num_rows
        table = table.set_column(table.column_names.index("startStep"), "startStep", pa.array([0] * n, pa.int64()))
        table = table.set_column(table.column_names.index("message_id"), "message_id", pa.array([message_id] * n, pa.int64()))
        return table.set_column(table.column_names.index("Values"), "Values", pa.array(accum(0, end), pa.float64()))

    table = pa.concat_tables([tp(3), tp(9), as_total(tp(9), 9, 900), tp(12), as_total(tp(12), 12, 1200)])
    found = windows(deaccumulate(table, "tp"))
    assert sorted(found) == [(0, 3), (3, 9), (9, 12)]
    for (a, b), values in found.items():
        assert_close(values, accum(a, b))


def _window_field(template, start, end, message_id, values):
    """``template`` (one tp field as a table) with the window ``start-end`` and the given values. The valid time
    moves with the end, so the reference time (``datetime - step``) stays the template's."""
    n = template.num_rows
    shift = pa.scalar(datetime.timedelta(hours=end - template["step"][0].as_py()), pa.duration("us"))
    valid = pc.add(template["datetime"], shift)
    template = template.set_column(template.column_names.index("datetime"), "datetime", valid)
    for name, value in (("startStep", start), ("step", end), ("message_id", message_id)):
        template = template.set_column(template.column_names.index(name), name, pa.array([value] * n, pa.int64()))
    return template.set_column(template.column_names.index("Values"), "Values", pa.array(values, pa.float64()))


def test_a_total_and_its_last_hour_alone(gfs_dir):
    # one HRRR file read alone: 0-12 and 11-12. 0-11 is (0-12) - (11-12), fields with the same end: the last hour
    # must not be swallowed by a 0-12 window
    template = GribReader(gfs_dir / GFS[12].name).where(variable="tp").to_table()
    table = pa.concat_tables([
        _window_field(template, 0, 12, 1, accum(0, 12)), _window_field(template, 11, 12, 2, accum(11, 12)),
    ])  # fmt: skip
    found = windows(deaccumulate(table, "tp"))
    assert sorted(found) == [(0, 11), (11, 12)]
    for (a, b), values in found.items():
        assert_close(values, accum(a, b))


def test_whole_windows_are_used_when_the_source_has_them(gfs_dir):
    # HRRR: hourly fields and run totals. A total from the source is used as it is, not rebuilt from the hourly
    # fields, whose packing errors would add up: here the 0-12 total differs from the sum of the pieces on purpose
    template = GribReader(gfs_dir / GFS[12].name).where(variable="tp").to_table()
    off = [v + 0.25 for v in accum(0, 12)]
    table = pa.concat_tables([
        _window_field(template, 0, 10, 1, accum(0, 10)), _window_field(template, 10, 11, 2, accum(10, 11)),
        _window_field(template, 11, 12, 3, accum(11, 12)), _window_field(template, 0, 12, 4, off),
    ])  # fmt: skip
    totals = windows(deaccumulate(table, "tp", cumulative=True))
    assert sorted(totals) == [(0, 10), (0, 11), (0, 12)]
    assert_close(totals[(0, 12)], off)
    assert_close(totals[(0, 11)], accum(0, 11))
    assert_close(windows(deaccumulate(table, "tp", interval=12))[(0, 12)], off)


# -- from_url: the rest of the index, and the indexes of other URLs

import json as _json  # noqa: E402

from rangeserver import RangeServer, make_idx, message_ranges  # noqa: E402


def _gfs_server_files(extra=None):
    files = {}
    for step, path in GFS.items():
        files[f"/gfs.f{step:03d}.grib2"] = path.read_bytes()
        files[f"/gfs.f{step:03d}.grib2.idx"] = make_idx(path).encode()
    files["/gfs06z.f009.grib2"] = GFS_06Z.read_bytes()
    files["/gfs06z.f009.grib2.idx"] = make_idx(GFS_06Z).encode()
    return files


def test_from_url_finds_the_previous_bucket_in_the_rest_of_its_index(tmp_path):
    # one remote file holding every step; only the 6-12 row is selected
    whole = tmp_path / "gfs.grib2"
    whole.write_bytes(b"".join(GFS[s].read_bytes() for s in (3, 6, 9, 12)))
    with RangeServer({"/gfs.grib2": whole.read_bytes(), "/gfs.grib2.idx": make_idx(whole).encode()}) as server:
        reader = GribReader.from_url(
            server.base + "/gfs.grib2", where={"variable": "TP", "forecast": "6-12 hour acc fcst"}
        ).with_derived(deaccumulated("tp"), original="drop")
        fields = list(reader)
        assert [(f.start_step, f.step) for f in fields] == [(9, 12)]
        assert_close(fields[0].get_data()["Values"].to_pylist(), accum(9, 12))
        # only rows of the same variable and level were fetched: tp messages, never tcc / tmax
        tp_offsets = {o for (o, _), m in zip(message_ranges(whole.read_bytes()), GribReader(whole)) if m.variable == "tp"}
        starts = [
            int(r.split("=")[1].split("-")[0])
            for path, r in server.requests
            if path == "/gfs.grib2" and r and r.startswith("bytes=")
        ]
        assert starts and set(starts) <= tp_offsets


def test_from_url_searches_other_urls_by_list_and_by_step_pattern():
    with RangeServer(_gfs_server_files()) as server:
        url = server.base + "/gfs.f012.grib2"
        listed = GribReader.from_url(url, where={"variable": "TP"}).with_derived(
            deaccumulated("tp"), original="drop", search=[server.base + "/gfs.f009.grib2", server.base + "/gfs06z.f009.grib2"]
        )
        fields = list(listed)
        # the 06 UTC run's f009 has another date in its index: never fetched, never used
        assert [(f.start_step, f.step) for f in fields] == [(9, 12)]
        assert_close(fields[0].get_data()["Values"].to_pylist(), accum(9, 12))
        assert not any(path == "/gfs06z.f009.grib2" for path, _ in server.requests)
        # a pattern: the steps 7 .. 11 are tried, those that don't exist are gaps no window needs
        pattern = GribReader.from_url(url, where={"variable": "TP"}).with_derived(
            deaccumulated("tp"), original="drop", search=server.base + "/gfs.f{step:03d}.grib2"
        )
        assert [(f.start_step, f.step) for f in pattern] == [(9, 12)]
        # cumulative windows need the start of the run: 3 and 6 are found too
        totals = deaccumulate(
            GribReader.from_url(url, where={"variable": "TP"}), "tp", cumulative=True,
            search=server.base + "/gfs.f{step:03d}.grib2",
        )
        assert_close(windows(totals)[(0, 12)], accum(0, 12))
        # without search=, the rest of this file has nothing: the 6-12 bucket is all it can give
        alone = list(GribReader.from_url(url, where={"variable": "TP"}).with_derived(deaccumulated("tp"), original="drop"))
        assert [(f.start_step, f.step) for f in alone] == [(6, 12)]


def test_from_url_a_search_url_that_fails_is_an_error_not_a_gap(monkeypatch):
    monkeypatch.setattr("gribtoarrow._remote.time.sleep", lambda seconds: None)
    # a step that is not published (404) is a gap; a server error that outlasts the retries must not pass for one
    files = _gfs_server_files()
    with RangeServer(files) as good, RangeServer(files, fail_first=100) as failing:
        url = good.base + "/gfs.f012.grib2"
        missing = GribReader.from_url(url, where={"variable": "TP"}).with_derived(
            deaccumulated("tp", on_gap="skip"), original="drop", search=[good.base + "/gfs.f010.grib2"]
        )
        assert [(f.start_step, f.step) for f in missing] == [(6, 12)]
        broken = GribReader.from_url(url, where={"variable": "TP"}).with_derived(
            deaccumulated("tp", on_gap="skip"), original="drop", search=[failing.base + "/gfs.f009.grib2"]
        )
        with pytest.raises(OSError, match="giving up after 7 attempts") as raised:
            list(broken)
        assert not isinstance(raised.value, FileNotFoundError)
    # a transient failure is retried
    with RangeServer(files) as good, RangeServer(files, fail_first=1) as flaky:
        url = good.base + "/gfs.f012.grib2"
        fields = list(GribReader.from_url(url, where={"variable": "TP"}).with_derived(
            deaccumulated("tp"), original="drop", search=[flaky.base + "/gfs.f009.grib2"]
        ))  # fmt: skip
        assert [(f.start_step, f.step) for f in fields] == [(9, 12)]


def test_from_url_with_an_ecmwf_index(tmp_path):
    data = ECMWF.read_bytes()
    lines = []
    for (offset, length), message in zip(message_ranges(data), GribReader(ECMWF)):
        row = {"date": "20260101", "time": "0000", "step": str(message.step), "levtype": "sfc",
               "param": message.variable, "_offset": offset, "_length": length}  # fmt: skip
        lines.append(_json.dumps(row))
    with RangeServer({"/fc.grib2": data, "/fc.index": ("\n".join(lines) + "\n").encode()}) as server:
        reader = GribReader.from_url(server.base + "/fc.grib2", where={"param": "tp", "step": "6"})
        fields = list(reader.with_derived(deaccumulated("tp"), original="drop"))
        assert [(f.start_step, f.step) for f in fields] == [(5, 6)]
        assert_close(fields[0].get_data()["Values"].to_pylist(), accum(5, 6, 1e-3), tol=1e-6)


# -- grids of derived fields: to_numpy_grid, to_xarray, to_geotiff, and points missing under a bitmap

MASKED = TESTS / "windows_masked.grib2"


def _by_point(table):
    return {(round(a, 6), round(o, 6)): v for a, o, v in zip(*(table[c].to_pylist() for c in ("Latitudes", "Longitudes", "Values")))}


def _grid_by_point(grid, np):
    lat, lon = (np.meshgrid(grid.lon, grid.lat)[::-1] if grid.lat.ndim == 1 else (grid.lat, grid.lon))
    return {(round(float(a), 6), round(float(o), 6)): float(v) for a, o, v in zip(lat.ravel(), lon.ravel(), grid.values.ravel())}


def test_to_numpy_grid_of_derived_fields(gfs_dir):
    np = pytest.importorskip("numpy")
    reader = GribReader(gfs_dir / GFS[12].name).where(variable="tp").with_derived(deaccumulated("tp"), original="drop")
    (field,) = list(reader)
    grid = field.to_numpy_grid()
    layout = GribReader(gfs_dir / GFS[12].name).where(variable="tp").__iter__().__next__().to_numpy_grid()
    assert grid.values.shape == layout.values.shape and grid.grid_type == layout.grid_type
    np.testing.assert_array_equal(grid.lat, layout.lat)
    np.testing.assert_array_equal(grid.lon, layout.lon)
    # the same values as get_data, laid out on the grid; the end field's own values are not used
    data = field.get_data(longitudes="file")
    assert _grid_by_point(grid, np) == pytest.approx(_by_point(data))
    assert sorted(_by_point(data).values()) == pytest.approx(sorted(accum(9, 12)))


def test_points_missing_under_a_bitmap_stay_missing():
    # points 0 and 7 are missing at every step, point 3 only at step 4: a difference of two missing values isn't 0
    np = pytest.importorskip("numpy")
    fields = list(GribReader(MASKED).with_derived(deaccumulated("tp"), original="drop"))
    assert [(f.start_step, f.step) for f in fields] == [(0, 1), (1, 2), (2, 3), (3, 4), (4, 5), (5, 6)]
    for f in fields:
        missing = {0, 7} | ({3} if 4 in (f.start_step, f.step) else set())
        values = f.get_data()["Values"].to_pylist()
        expected = accum(f.start_step, f.step, 1e-3)
        for p in range(POINTS):
            if p in missing:
                assert values[p] is None  # null, as GribMessage.get_data gives them
            else:
                assert abs(values[p] - expected[p]) <= 1e-6
        grid = f.to_numpy_grid()
        assert int(np.isnan(grid.values).sum()) == len(missing)
    # a window over the step that lacks point 3 is still known there: 3-6 is 0-6 minus 0-3
    table = deaccumulate(GribReader(MASKED), "tp", interval=3)
    by_window = windows(table)
    assert by_window[(3, 6)][3] == pytest.approx(accum(3, 6, 1e-3)[3], abs=1e-6)
    assert by_window[(3, 6)][0] is None and by_window[(0, 3)][7] is None


def test_points_missing_under_a_bitmap_at_locations_are_null():
    data = next(iter(GribReader(MASKED))).get_data()
    lat, lon = data["Latitudes"].to_pylist(), data["Longitudes"].to_pylist()
    locations = pa.table({"lat": [lat[0], lat[1]], "lon": [lon[0], lon[1]]})
    reader = GribReader(MASKED).with_locations(locations).with_derived(deaccumulated("tp"), original="drop")
    for f in reader:
        values = f.get_data_with_locations()["value"].to_pylist()
        assert values[0] is None and values[1] == pytest.approx(accum(f.start_step, f.step, 1e-3)[1], abs=1e-6)


def test_to_xarray_of_a_derived_field(gfs_dir):
    np = pytest.importorskip("numpy")
    pytest.importorskip("xarray")
    (field,) = list(
        GribReader(gfs_dir / GFS[12].name).where(variable="tp").with_derived(deaccumulated("tp"), original="drop")
    )
    da = field.to_xarray()
    np.testing.assert_array_equal(da.values, field.to_numpy_grid().values)
    assert da.attrs["GRIB_startStep"] == 9 and da.attrs["GRIB_stepType"] == "accum"
    assert da.coords["step"].values == np.timedelta64(12, "h")


def test_to_geotiff_of_a_derived_field(gfs_dir, tmp_path):
    np = pytest.importorskip("numpy")
    rasterio = pytest.importorskip("rasterio")
    (field,) = list(
        GribReader(gfs_dir / GFS[12].name).where(variable="tp").with_derived(deaccumulated("tp"), original="drop")
    )
    path = tmp_path / "tp_9_12.tif"
    field.to_geotiff(path)
    with rasterio.open(path) as dataset:
        band = dataset.read(1)
        tags = dataset.tags(1)  # band tags
    np.testing.assert_allclose(band, field.to_numpy_grid().values.astype(np.float32))
    assert tags["startStep"] == "9" and tags["stepType"] == "accum"


# -- Parquet datasets written by to_parquet: read one field at a time

def _rows(table):
    keys = ("startStep", "step", "Latitudes", "Longitudes")
    columns = [c for c in (*keys, "Values") if c in table.column_names]
    return table.select(columns).sort_by([(c, "ascending") for c in keys if c in columns]).to_pylist()


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"max_workers": 3},
        {"partition_by": ["shortName", "step"]},
        {"row_group_size": 7, "max_workers": 1},  # a field spread over row groups, and row groups holding two fields
        {"single_file": True},
    ],
    ids=["long", "workers", "partitioned", "small_row_groups", "single_file"],
)
def test_parquet_dataset_gives_the_windows_of_its_grib(tmp_path, options):
    path = tmp_path / ("tp.parquet" if options.get("single_file") else "tp")
    GribReader(ECMWF).to_parquet(path, **options)
    for kwargs in ({}, {"interval": 3}, {"cumulative": True, "interval": 2}, {"rate": True}):
        expected = deaccumulate(GribReader(ECMWF), "tp", **kwargs)
        got = deaccumulate(path, "tp", **kwargs)
        assert _rows(got) == _rows(expected), kwargs
        assert got.schema.field("Values").metadata == expected.schema.field("Values").metadata


def test_parquet_gfs_buckets_and_means(gfs_dir, tmp_path):
    for step in (3, 6, 9, 12):  # GFS: one file per step, each written under one dataset directory
        GribReader(gfs_dir / GFS[step].name).to_parquet(tmp_path / "gfs" / f"f{step:03d}")
    assert _rows(deaccumulate(tmp_path / "gfs", "tp")) == _rows(deaccumulate(gfs_files(gfs_dir, 3, 6, 9, 12), "tp"))
    means = time_mean(tmp_path / "gfs", ["tcc"])
    assert _rows(means) == _rows(time_mean(gfs_files(gfs_dir, 3, 6, 9, 12), ["tcc"]))


def test_parquet_normalized_layout(tmp_path):
    GribReader(ECMWF).to_parquet(tmp_path / "n", layout="normalized")
    got = deaccumulate(tmp_path / "n", "tp")
    assert "grid_id" in got.column_names and "point" in got.column_names and "Latitudes" not in got.column_names
    grid = pq.read_table(tmp_path / "n" / "grid")
    joined = got.join(grid, ["grid_id", "point"])
    assert _rows(joined) == _rows(deaccumulate(GribReader(ECMWF), "tp"))


def test_parquet_reads_each_field_once(tmp_path, monkeypatch):
    from gribtoarrow import _parquet_windows

    GribReader(ECMWF).to_parquet(tmp_path / "tp", max_workers=1)
    reads = []
    original = _parquet_windows._Reader.close

    def close(self):
        reads.append((self.reads, self.peak))
        original(self)

    monkeypatch.setattr(_parquet_windows._Reader, "close", close)
    deaccumulate(tmp_path / "tp", "tp")
    # 12 hourly windows from 12 fields: each read once, and at most two held (the window's end and the field before)
    assert reads == [(12, 2)]


def test_parquet_errors(tmp_path):
    GribReader(ECMWF).to_parquet(tmp_path / "tp")
    with pytest.raises(ValueError, match="variable="):
        deaccumulate(tmp_path / "tp")
    with pytest.raises(ValueError, match="no field of 'sf'"):
        deaccumulate(tmp_path / "tp", "sf")
    pq.write_table(GribReader(ECMWF).to_table().drop_columns(["startStep"]), tmp_path / "old.parquet")
    with pytest.raises(ValueError, match="startStep"):
        deaccumulate(tmp_path / "old.parquet", "tp")


def _duckdb_windows(path):
    """The recipe in docs/interoperability.md."""
    duckdb = pytest.importorskip("duckdb")
    return duckdb.sql(f"""
        SELECT shortName, level, datetime,
               coalesce(lag(step) OVER w, startStep) AS startStep,
               step,
               Latitudes, Longitudes,
               greatest(Values - coalesce(lag(Values) OVER w, 0), 0) AS Values
        FROM read_parquet('{path}/**/*.parquet')
        WHERE shortName = 'tp'
        WINDOW w AS (
            PARTITION BY shortName, level, typeOfLevel, datetime - to_hours(step), startStep, Latitudes, Longitudes
            ORDER BY step
        )
    """).to_arrow_table()


def test_duckdb_recipe_matches_deaccumulate(gfs_dir, tmp_path):
    GribReader(ECMWF).to_parquet(tmp_path / "ecmwf")
    for step in (3, 6, 9, 12):
        GribReader(gfs_dir / GFS[step].name).to_parquet(tmp_path / "gfs" / f"f{step:03d}")
    for name, source in (("ecmwf", GribReader(ECMWF)), ("gfs", gfs_files(gfs_dir, 3, 6, 9, 12))):
        sql = _rows(_duckdb_windows(tmp_path / name))
        ours = _rows(deaccumulate(source, "tp"))
        assert len(sql) == len(ours)
        for a, b in zip(sql, ours):
            assert a.keys() == b.keys() and all(
                a[k] == b[k] if k != "Values" else abs(a[k] - b[k]) <= 1e-9 for k in a
            ), (name, a, b)



# -- the *_fields generators: the same windows, one table at a time

def _sources(gfs_dir, tmp_path):
    """The GFS tp windows' sources: a list of files, a reader, a table and a Parquet dataset of the same fields."""
    for step in (3, 6, 9, 12):
        GribReader(gfs_dir / GFS[step].name).to_parquet(tmp_path / "gfs" / f"f{step:03d}")
    table = pa.concat_tables([GribReader(gfs_dir / GFS[s].name).to_table() for s in (3, 6, 9, 12)])
    return {
        "files": gfs_files(gfs_dir, 3, 6, 9, 12),
        "reader": lambda: GribReader(gfs_dir / GFS[12].name),  # a reader is iterated once: a new one per call
        "table": table,
        "parquet": tmp_path / "gfs",
    }


@pytest.mark.parametrize("kind", ["files", "reader", "table", "parquet"])
def test_fields_generators_give_the_windows_of_the_table_functions(gfs_dir, tmp_path, kind):
    sources = _sources(gfs_dir, tmp_path)
    for function, fields, kwargs in (
        (deaccumulate, deaccumulate_fields, {"variable": "tp"}),
        (deaccumulate, deaccumulate_fields, {"variable": "tp", "interval": 6, "rate": True}),
        (time_mean, time_mean_fields, {"variable": ["tcc"]}),
        (time_extremes, time_extremes_fields, {"variable": "tmax", "statistic": "max", "interval": 12}),
    ):
        source = sources[kind]() if kind == "reader" else sources[kind]
        tables = list(fields(source, **kwargs))
        assert all(isinstance(t, pa.Table) for t in tables) and len(tables) > 0
        windows_seen = [(t["startStep"][0].as_py(), t["step"][0].as_py()) for t in tables]
        assert len(set(windows_seen)) == len(windows_seen)  # one table per window
        source = sources[kind]() if kind == "reader" else sources[kind]
        assert _rows(pa.concat_tables(tables)) == _rows(function(source, **kwargs)), (fields.__name__, kwargs)


def test_fields_generator_writes_parquet_one_window_at_a_time(tmp_path):
    GribReader(ECMWF).to_parquet(tmp_path / "tp")
    writer = None
    for table in deaccumulate_fields(tmp_path / "tp", "tp"):
        if writer is None:
            writer = pq.ParquetWriter(tmp_path / "hourly.parquet", table.schema)
        writer.write_table(table)
    assert writer is not None
    writer.close()
    assert _rows(pq.read_table(tmp_path / "hourly.parquet")) == _rows(deaccumulate(GribReader(ECMWF), "tp"))


def test_fields_generator_gaps(gfs_dir, tmp_path):
    (gfs_dir / GFS[6].name).unlink()  # 3-6 can't be known
    files = gfs_files(gfs_dir, 3, 9, 12)
    # files: the gap between files is known at the end; the windows yielded before it are valid
    seen = []
    with pytest.raises(ValueError, match="3-6"):
        for table in deaccumulate_fields(files, "tp"):
            seen.append((table["startStep"][0].as_py(), table["step"][0].as_py()))
    assert sorted(seen) == [(0, 3), (6, 9), (9, 12)]
    tables = list(deaccumulate_fields(files, "tp", on_gap="null"))
    last = tables[-1]
    assert (last["startStep"][0].as_py(), last["step"][0].as_py()) == (3, 6) and last["Values"].null_count == POINTS
    # Parquet: planned when called, so the gap raises before anything is read
    for step in (3, 9, 12):
        GribReader(gfs_dir / GFS[step].name).to_parquet(tmp_path / "gfs" / f"f{step:03d}")
    with pytest.raises(ValueError, match="3-6"):
        deaccumulate_fields(tmp_path / "gfs", "tp")


def test_fields_generator_errors(tmp_path):
    with pytest.raises(TypeError, match="to_parquet dataset"):
        deaccumulate_fields(42, "tp")
    with pytest.raises(ValueError, match="no accum window of 'sf'"):
        list(deaccumulate_fields(GribReader(ECMWF), "sf"))
    GribReader(ECMWF).to_parquet(tmp_path / "tp")
    with pytest.raises(ValueError, match="statistic='max' or 'min'"):
        time_extremes(tmp_path / "tp", "tp", interval=6)
    with pytest.raises(ValueError, match="statistic='max' or 'min'"):
        time_extremes_fields(tmp_path / "tp", "tp", interval=6)


# -- means of 2 m temperature: the time mean of instantaneous fields, the midrange of max / min fields

T2_ECMWF = TESTS / "windows_temperature_ecmwf.grib2"  # 2t hourly to 12 then 3 hourly to 24; mx2t3 / mn2t3
T2_GFS = TESTS / "windows_temperature_gfs.grib2"  # 2t 3 hourly to 24; tmax / tmin over 0-6 .. 18-24
T2_ECMWF_STEPS = [*range(13), 15, 18, 21, 24]


def sample(s, p):
    return 270.0 + ((7 * s + 3 * p) % 17) / 2


def trapezoid(steps, a, b):
    inside = [s for s in steps if a <= s <= b]
    return [
        sum((s1 - s0) * (sample(s0, p) + sample(s1, p)) / 2 for s0, s1 in zip(inside, inside[1:])) / (b - a)
        for p in range(POINTS)
    ]


def midrange(a, b):
    highest = [max(275.0 + ((3 * t + p) % 11) for t in range(a + 1, b + 1)) for p in range(POINTS)]
    lowest = [min(265.0 + ((5 * t + 2 * p) % 9) for t in range(a + 1, b + 1)) for p in range(POINTS)]
    return [(h + low) / 2 for h, low in zip(highest, lowest)]


@pytest.mark.parametrize(("path", "steps"), [(T2_ECMWF, T2_ECMWF_STEPS), (T2_GFS, list(range(0, 25, 3)))])
def test_time_mean_of_instantaneous_fields_is_the_trapezoid(path, steps):
    daily = time_mean(path, "2t", interval=24)
    assert set(daily["shortName"].to_pylist()) == {"avg_2t"}  # ecCodes' time mean of 2t
    assert set(daily["parameterId"].to_pylist()) == {228004}
    got = windows(daily)
    assert list(got) == [(0, 24)]
    assert_close(got[(0, 24)], trapezoid(steps, 0, 24))
    # by default the windows between consecutive steps: the mean of their two values
    each = windows(time_mean(path, "2t"))
    assert list(each) == list(zip(steps, steps[1:]))
    for a, b in each:
        assert_close(each[(a, b)], trapezoid(steps, a, b))
    # cumulative: from the start to each step
    running = windows(time_mean(path, "2t", cumulative=True))
    assert list(running) == [(0, b) for b in steps[1:]]
    assert_close(running[(0, 15)], trapezoid(steps, 0, 15))


def test_uneven_steps_weigh_by_the_time_they_cover():
    got = windows(time_mean(T2_ECMWF, "2t", interval=12))
    assert list(got) == [(0, 12), (12, 24)]
    assert_close(got[(12, 24)], trapezoid(T2_ECMWF_STEPS, 12, 24))  # 3 hourly: 12, 15, ... 24
    samples = [sum(sample(s, p) for s in (12, 15, 18, 21, 24)) / 5 for p in range(POINTS)]
    assert any(abs(x - y) > 1e-3 for x, y in zip(got[(12, 24)], samples))  # not the plain mean of the samples


@pytest.mark.parametrize("path", [T2_ECMWF, T2_GFS])
def test_midrange_of_the_max_and_min_fields(path):
    daily = time_mean(path, "2t", interval=24, method="midrange")
    assert set(daily["shortName"].to_pylist()) == {"midrange_2t"}
    assert daily["parameterId"].null_count == daily.num_rows  # no ecCodes parameter is a midrange
    got = windows(daily)
    assert list(got) == [(0, 24)]
    assert_close(got[(0, 24)], midrange(0, 24))
    halves = windows(time_mean(path, "2t", interval=12, method="midrange"))
    assert list(halves) == [(0, 12), (12, 24)]
    assert_close(halves[(12, 24)], midrange(12, 24))


def test_midrange_without_interval_pairs_the_windows_as_stored():
    got = windows(time_mean(T2_ECMWF, "2t", method="midrange"))
    assert list(got) == [(a, a + 3) for a in range(0, 24, 3)]  # mx2t3 / mn2t3
    assert_close(got[(9, 12)], midrange(9, 12))


@pytest.mark.parametrize("path", [T2_ECMWF, T2_GFS])
def test_both_means(path):
    both = time_mean(path, "2t", interval=24, method="both")
    assert sorted(set(both["shortName"].to_pylist())) == ["avg_2t", "midrange_2t"]
    time = time_mean(path, "2t", interval=24)
    mid = time_mean(path, "2t", interval=24, method="midrange")
    assert _rows(both.filter(pc.equal(both["shortName"], "avg_2t"))) == _rows(time)
    assert _rows(both.filter(pc.equal(both["shortName"], "midrange_2t"))) == _rows(mid)


def test_both_means_on_a_reader_are_derived_fields():
    reader = GribReader(T2_GFS).with_derived(averaged("2t", interval=24, method="both"), original="drop")
    fields = list(reader)
    assert [(f.variable, f.step_type, f.start_step, f.step) for f in fields] == [
        ("avg_2t", "avg", 0, 24),
        ("midrange_2t", "midrange", 0, 24),
    ]
    mean, mid = fields
    assert mean.try_get_key("paramId") == 228004 and mean.try_get_key("shortName") == "avg_2t"
    assert mid.try_get_key("paramId") is None and mid.try_get_key("stepType") == "midrange"
    assert mean.units == mid.units == "K"
    assert_close(mean.get_data()["Values"].to_pylist(), trapezoid(range(0, 25, 3), 0, 24))
    assert_close(mid.get_data()["Values"].to_pylist(), midrange(0, 24))
    # each window comes after the last of its fields in the file: the 24 h 2t, then tmin 18-24
    retained = [f.variable for f in GribReader(T2_GFS).with_derived(averaged("2t", interval=24, method="both"))]
    assert retained.index("avg_2t") == retained.index("2t", 8) + 1
    assert retained[-1] == "midrange_2t" and retained[-2] == "tmin"


@pytest.mark.parametrize("kind", ["table", "parquet", "fields"])
def test_both_means_of_a_table_and_a_parquet_dataset(tmp_path, kind):
    expected = time_mean(T2_ECMWF, "2t", interval=24, method="both")
    if kind == "table":
        source = GribReader(T2_ECMWF).to_table()
    elif kind == "parquet":
        GribReader(T2_ECMWF).to_parquet(tmp_path / "t2")
        source = tmp_path / "t2"
    else:
        tables = list(time_mean_fields(T2_ECMWF, "2t", interval=24, method="both"))
        assert len(tables) == 2
        assert _rows(pa.concat_tables(tables)) == _rows(expected)
        return
    got = time_mean(source, "2t", interval=24, method="both")
    for name in ("avg_2t", "midrange_2t"):
        assert _rows(got.filter(pc.equal(got["shortName"], name))) == _rows(
            expected.filter(pc.equal(expected["shortName"], name))
        ), name


def _copy_without(source, target, drop):
    """``source`` without the messages ``drop(message)`` is true of (GRIB files are their messages end to end)."""
    data = source.read_bytes()
    kept = []
    for m in GribReader(source):
        if not drop(m):
            offset = int(m.try_get_key("offset"))
            kept.append(data[offset : offset + int(m.try_get_key("totalLength"))])
    target.write_bytes(b"".join(kept))
    return target


def test_time_mean_gaps(tmp_path):
    gapped = _copy_without(T2_GFS, tmp_path / "t2.grib2", lambda m: m.variable == "2t" and m.step == 12)
    with pytest.raises(ValueError, match="windows missing"):
        time_mean(gapped, "2t", interval=12)
    nulls = windows(time_mean(gapped, "2t", interval=12, on_gap="null"))
    assert nulls == {(12, 24): [None] * POINTS}  # (0-12 ends on the missing step: no field of the file ends it)
    # a missing step inside a window is bridged: 9 to 15 by their mean
    daily = windows(time_mean(gapped, "2t", interval=24))
    assert_close(daily[(0, 24)], trapezoid([0, 3, 6, 9, 15, 18, 21, 24], 0, 24))


def test_custom_extremes_and_errors():
    got = time_mean(T2_ECMWF, "air", interval=24, method="midrange", extremes=("mx2t3", "mn2t3"))
    assert set(got["shortName"].to_pylist()) == {"midrange_air"}
    assert_close(windows(got)[(0, 24)], midrange(0, 24))
    with pytest.raises(ValueError, match="needs the variable"):
        averaged(method="midrange")
    with pytest.raises(ValueError, match="no max / min variables of '2d'"):
        averaged("2d", method="midrange")
    with pytest.raises(ValueError, match="method must be"):
        averaged("2t", method="mean")
    with pytest.raises(ValueError, match="one variable"):
        averaged(["2t", "2d"], method="midrange", extremes=("mx2t3", "mn2t3"))
    with pytest.raises(ValueError, match="pair"):
        averaged("2t", method="midrange", extremes=[("mx2t3",)])


def test_both_means_of_one_file_per_step(tmp_path):
    # as GFS publishes: f003 holds 2t at 3, f006 2t at 6 and tmax / tmin 0-6 ...
    files = [
        str(_copy_without(T2_GFS, tmp_path / f"t2.f{step:03d}", lambda m, step=step: m.step != step))
        for step in range(0, 25, 3)
    ]
    for kwargs in ({"interval": 24}, {"interval": 12}, {}):
        expected = time_mean(T2_GFS, "2t", method="both", **kwargs)
        got = time_mean(files[::-1], "2t", method="both", **kwargs)  # in any order
        for name in ("avg_2t", "midrange_2t"):
            assert _rows(got.filter(pc.equal(got["shortName"], name))) == _rows(
                expected.filter(pc.equal(expected["shortName"], name))
            ), (name, kwargs)


# -- degree days: max(0, base - T) / max(0, T - base) of the daily mean

DAILY = {
    "time": lambda path, steps: trapezoid(steps, 0, 24),
    "midrange": lambda path, steps: midrange(0, 24),
}
BASE_C = 1.0  # 274.15 K: the daily means of the fixtures (about 270 to 279 K) are on both sides of it


def expected_degree_days(path, method, kind, base_kelvin=BASE_C + 273.15, scale=1.0):
    steps = T2_ECMWF_STEPS if path == T2_ECMWF else list(range(0, 25, 3))
    mean = DAILY[method](path, steps)
    if kind == "heating":
        return [max(0.0, base_kelvin - t) * scale for t in mean]
    return [max(0.0, t - base_kelvin) * scale for t in mean]


@pytest.mark.parametrize("path", [T2_ECMWF, T2_GFS])
@pytest.mark.parametrize(
    ("method", "base"),
    # the fixtures' time means vary around 274 K, but their midrange is 275 K at every point: so one base above and
    # one below it, and the base 275 K itself, which gives exactly 0 both ways
    [("time", BASE_C), ("midrange", 0.0), ("midrange", 3.0), ("midrange", 275.0 - 273.15)],
)
@pytest.mark.parametrize("kind", ["heating", "cooling"])
def test_degree_days_by_hand(path, method, base, kind):
    table = time_degree_days(path, "2t", kind=kind, base=base, method=method)
    prefix = "hdd" if kind == "heating" else "cdd"
    assert set(table["shortName"].to_pylist()) == {f"{prefix}_2t"}
    assert table["parameterId"].null_count == table.num_rows  # no ecCodes parameter is a degree day
    got = windows(table)
    assert list(got) == [(0, 24)]
    expected = expected_degree_days(path, method, kind, base_kelvin=base + 273.15)
    assert_close(got[(0, 24)], expected)
    if method == "time":
        assert any(x == 0.0 for x in expected) and any(x > 0.0 for x in expected)  # both sides of the base
    assert [x for x in got[(0, 24)] if x is not None and x < 0] == []  # clipped at exactly 0
    assert sum(x == 0.0 for x in got[(0, 24)]) == sum(x == 0.0 for x in expected)


def test_degree_days_default_base_is_18_degc():
    got = windows(time_degree_days(T2_GFS, "2t"))[(0, 24)]  # heating, 291.15 K: above every mean
    assert_close(got, [291.15 - t for t in trapezoid(range(0, 25, 3), 0, 24)])
    assert all(x == 0.0 for x in windows(time_degree_days(T2_GFS, "2t", kind="cooling"))[(0, 24)])


@pytest.mark.parametrize("kind", ["heating", "cooling"])
def test_degree_days_base_units(kind):
    kelvin = BASE_C + 273.15
    c = windows(time_degree_days(T2_GFS, kind=kind, base=BASE_C))[(0, 24)]
    k = windows(time_degree_days(T2_GFS, kind=kind, base=kelvin, base_units="K"))[(0, 24)]
    assert_close(k, c)
    fahrenheit = (BASE_C * 9 / 5) + 32
    f = windows(time_degree_days(T2_GFS, kind=kind, base=fahrenheit, base_units="degF"))[(0, 24)]
    assert_close(f, [x * 9 / 5 for x in c])  # degF days
    assert_close(f, expected_degree_days(T2_GFS, "time", kind, scale=9 / 5))
    assert any(x > 0 for x in f)
    assert degree_days(base_units="degF").degree.units == "degF day"
    assert degree_days(base_units="degC").degree.units == degree_days(base_units="K").degree.units == "K day"


def test_degree_days_both_kinds():
    both = time_degree_days(T2_ECMWF, kind="both", base=BASE_C)
    assert sorted(set(both["shortName"].to_pylist())) == ["cdd_2t", "hdd_2t"]
    for kind, name in (("heating", "hdd_2t"), ("cooling", "cdd_2t")):
        single = time_degree_days(T2_ECMWF, kind=kind, base=BASE_C)
        assert _rows(both.filter(pc.equal(both["shortName"], name))) == _rows(single)
    hdd, cdd = (windows(both, n)[(0, 24)] for n in ("hdd_2t", "cdd_2t"))
    assert all(h == 0.0 or c == 0.0 for h, c in zip(hdd, cdd))  # one of them is 0 at each point


@pytest.mark.parametrize("path", [T2_ECMWF, T2_GFS])
@pytest.mark.parametrize("method", ["time", "midrange"])
def test_degree_days_on_a_reader(path, method):
    reader = GribReader(path).with_derived(
        degree_days("2t", kind="both", base=BASE_C, method=method), original="drop"
    )
    fields = [f for f in reader if getattr(f, "derived", False)]  # (the fields a method does not use are kept)
    assert [(f.variable, f.step_type, f.units, f.start_step, f.step) for f in fields] == [
        ("hdd_2t", "degree_days", "K day", 0, 24),
        ("cdd_2t", "degree_days", "K day", 0, 24),
    ]
    hdd, cdd = fields
    assert hdd.try_get_key("shortName") == "hdd_2t" and hdd.try_get_key("paramId") is None
    assert hdd.try_get_key("stepType") == "degree_days" and hdd.try_get_key("units") == "K day"
    assert_close(hdd.get_data()["Values"].to_pylist(), expected_degree_days(path, method, "heating"))
    assert_close(cdd.get_data()["Values"].to_pylist(), expected_degree_days(path, method, "cooling"))
    f = [
        x
        for x in GribReader(path).with_derived(degree_days(base=65, base_units="degF", method=method), original="drop")
        if getattr(x, "derived", False)
    ]
    assert f[0].units == "degF day"
    assert_close(
        f[0].get_data()["Values"].to_pylist(),
        expected_degree_days(path, method, "heating", base_kelvin=(65 - 32) * 5 / 9 + 273.15, scale=9 / 5),
    )
    reader = GribReader(path).with_derived(degree_days(short_name="h", units="X", method=method), original="drop")
    renamed = next(f for f in reader if getattr(f, "derived", False))
    assert (renamed.variable, renamed.units) == ("h", "X")


@pytest.mark.parametrize("method", ["time", "midrange"])
@pytest.mark.parametrize("path", [T2_ECMWF, T2_GFS])
def test_degree_days_of_every_source_agree(tmp_path, path, method):
    kwargs = {"kind": "both", "base": BASE_C, "method": method}
    expected = time_degree_days(path, "2t", **kwargs)
    GribReader(path).to_parquet(tmp_path / "t2")
    for source in (GribReader(path).to_table(), tmp_path / "t2", GribReader(path), [path]):
        got = time_degree_days(source, "2t", **kwargs)
        assert _rows(got) == _rows(expected) or sorted(set(got["shortName"].to_pylist())) == ["cdd_2t", "hdd_2t"]
        for name in ("hdd_2t", "cdd_2t"):
            assert _rows(got.filter(pc.equal(got["shortName"], name))) == _rows(
                expected.filter(pc.equal(expected["shortName"], name))
            ), (name, type(source).__name__)
    for source in (GribReader(path).to_table(), tmp_path / "t2", path):
        streamed = list(time_degree_days_fields(source, "2t", **kwargs))
        assert len(streamed) == 2
        assert _rows(pa.concat_tables(streamed)) == _rows(expected)


def test_degree_days_of_one_file_per_step(tmp_path):
    files = [
        str(_copy_without(T2_GFS, tmp_path / f"t2.f{step:03d}", lambda m, step=step: m.step != step))
        for step in range(0, 25, 3)
    ]
    for method in ("time", "midrange"):
        expected = time_degree_days(T2_GFS, "2t", kind="both", base=BASE_C, method=method)
        got = time_degree_days(files[::-1], "2t", kind="both", base=BASE_C, method=method)  # in any order
        for name in ("hdd_2t", "cdd_2t"):
            assert _rows(got.filter(pc.equal(got["shortName"], name))) == _rows(
                expected.filter(pc.equal(expected["shortName"], name))
            ), (name, method)


def test_degree_days_gaps_and_nulls(tmp_path):
    # a step missing inside the day is bridged, as for the time mean
    (tmp_path / "bridged").mkdir()
    bridged = _copy_without(T2_GFS, tmp_path / "bridged" / "t2.grib2", lambda m: m.variable == "2t" and m.step == 12)
    steps = [0, 3, 6, 9, 15, 18, 21, 24]
    got = windows(time_degree_days(bridged, "2t", base=BASE_C, kind="both"), "hdd_2t")[(0, 24)]
    assert_close(got, [max(0.0, BASE_C + 273.15 - t) for t in trapezoid(steps, 0, 24)])
    # a missing max field: the day has no midrange, so no degree days (null, or an error)
    (tmp_path / "gap").mkdir()  # (a reader also looks in the other files of its directory)
    gapped = _copy_without(T2_GFS, tmp_path / "gap" / "gap.grib2", lambda m: m.variable == "tmax" and m.start_step == 6)
    with pytest.raises(ValueError, match="missing"):
        time_degree_days(gapped, "2t", method="midrange")
    nulls = windows(time_degree_days(gapped, "2t", method="midrange", on_gap="null"))
    assert nulls == {(0, 24): [None] * POINTS}


def test_degree_days_errors():
    with pytest.raises(ValueError, match="24 hours"):
        time_degree_days(T2_GFS, "2t", interval=12)
    with pytest.raises(ValueError, match="24 hours"):
        list(time_degree_days_fields(T2_ECMWF, "2t", interval=6, method="midrange"))
    with pytest.raises(ValueError, match="24 hours"):
        time_degree_days(GribReader(T2_GFS).to_table(), "2t", interval=6)
    with pytest.raises(ValueError, match="24 hours"):
        list(GribReader(T2_GFS).with_derived(degree_days("2t", interval=12), original="drop"))
    with pytest.raises(ValueError, match="kind must be"):
        degree_days(kind="warming")
    with pytest.raises(ValueError, match="base_units must be"):
        degree_days(base_units="degR")
    with pytest.raises(ValueError, match="base must be"):
        degree_days(base=float("nan"))
    with pytest.raises(ValueError, match="base must be"):
        degree_days(base="18")
    with pytest.raises(ValueError, match="method must be"):
        degree_days(method="both")
    with pytest.raises(ValueError, match="interval"):
        degree_days(interval=None)
    with pytest.raises(TypeError, match="one variable"):
        degree_days(["2t"])
    with pytest.raises(ValueError, match="short_name"):
        degree_days(kind="both", short_name="dd")


def test_degree_days_need_kelvin(monkeypatch):
    # the source's units are those of the daily mean: a field not in K is refused
    reader = GribReader(T2_GFS).with_derived(degree_days("2t"), original="drop")
    field = next(f for f in reader if getattr(f, "derived", False))
    monkeypatch.setattr(DerivedField, "_source_units", lambda self: "degC")
    with pytest.raises(ValueError, match="need temperatures in K"):
        field.get_data()
