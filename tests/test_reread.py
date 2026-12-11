"""Regression tests for #69: a GribReader can be consumed any number of times (every pass rewinds the source).

Each test reads the SAME reader twice (or more) and checks that the results are equal and non-empty.
"""

import io
import os
import threading
import warnings
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from rangeserver import message_ranges

import gribtoarrow as gta
from gribtoarrow import DerivedField, GribReader

TESTS = Path(__file__).resolve().parent
GEP = TESTS / "gep01.t00z.pgrb2a.0p50.f003"  # 85 GRIB2 messages, has u and v for wind
MULTI = TESTS / "multi_version_multi_grids.grib"  # 12 messages, GRIB1 and GRIB2
ECMWF = TESTS / "windows_ecmwf_tp.grib2"  # accumulated tp fields
LOCATIONS = {"lat": [51.5], "lon": [-0.1], "name": ["London"]}


def describe(message):
    return (message.get_grib_message_id(), message.get_short_name(), message.get_step())


def names(reader):
    return [describe(m) for m in reader]


# 1. path


def test_path_list_twice():
    reader = GribReader(GEP)
    first = list(reader)
    second = list(reader)
    assert len(first) == 85
    assert len(second) == 85
    assert [describe(m) for m in first] == [describe(m) for m in second]


def test_path_to_table_twice():
    reader = GribReader(GEP)
    first = reader.to_table()
    second = reader.to_table()
    assert first.num_rows > 0
    assert first.equals(second)


# 2. bytes


def test_from_bytes_list_and_table_twice():
    reader = GribReader.from_bytes(MULTI.read_bytes())
    first = list(reader)
    second = list(reader)
    assert len(first) == 12
    assert [describe(m) for m in first] == [describe(m) for m in second]
    table = reader.to_table()
    assert table.num_rows > 0
    assert table.equals(reader.to_table())


# 3. ranges (local file and index-driven)


def test_from_ranges_twice():
    data = GEP.read_bytes()
    reader = GribReader.from_ranges(GEP, message_ranges(data)[:10])
    first = list(reader)
    second = list(reader)
    assert len(first) == 10
    assert [describe(m) for m in first] == [describe(m) for m in second]
    assert reader.to_table().equals(reader.to_table())


def test_from_ranges_file_object_twice():
    data = GEP.read_bytes()
    reader = GribReader.from_ranges(io.BytesIO(data), message_ranges(data)[5:8])
    assert len(list(reader)) == 3
    assert len(list(reader)) == 3


# 4. wind


def test_wind_twice():
    reader = GribReader(GEP)
    first = gta.wind(reader)
    second = gta.wind(reader)
    assert first.num_rows > 0
    assert first.equals(second)


def test_to_table_then_wind():
    # the original bug: the second pass used to be empty and raised "no '10u' or '10v' field found"
    reader = GribReader(GEP)
    assert reader.to_table().num_rows > 0
    out = gta.wind(reader)
    assert out.num_rows > 0
    assert out.equals(gta.wind(GribReader(GEP)))


# 5. map and to_parquet


def test_map_twice():
    reader = GribReader(MULTI)
    first = list(reader.map(lambda m: (m.get_grib_message_id(), m.get_short_name())))
    second = list(reader.map(lambda m: (m.get_grib_message_id(), m.get_short_name())))
    assert len(first) == 12
    assert first == second


def test_to_parquet_twice(tmp_path):
    reader = GribReader(MULTI)
    first = reader.to_parquet(tmp_path / "first", max_workers=2)
    second = reader.to_parquet(tmp_path / "second", max_workers=2)
    assert first.rows > 0
    assert first.rows == second.rows
    assert (
        pq.read_table(tmp_path / "first").num_rows
        == pq.read_table(tmp_path / "second").num_rows
    )


# 6. derived fields


def test_with_derived_twice():
    reader = GribReader(ECMWF).with_derived(gta.deaccumulated("tp"))
    first = list(reader)
    second = list(reader)
    derived = [f for f in first if isinstance(f, DerivedField)]
    assert derived, "deaccumulated tp fields should be present"
    assert [(f.variable, f.step, f.valid_time) for f in first] == [
        (f.variable, f.step, f.valid_time) for f in second
    ]
    assert reader.to_table().equals(reader.to_table())


def test_with_derived_table_twice_without_original():
    reader = GribReader(ECMWF).with_derived(gta.deaccumulated("tp"), original="drop")
    first = reader.to_table()
    assert first.num_rows > 0
    assert first.equals(reader.to_table())


# 7. where and with_locations


def test_where_twice():
    reader = GribReader(GEP).where(variable="t")
    first = list(reader)
    second = list(reader)
    assert 0 < len(first) < 85
    assert [describe(m) for m in first] == [describe(m) for m in second]


def test_where_and_locations_twice():
    reader = GribReader(GEP).where(variable="t").with_locations(LOCATIONS)
    first = reader.to_table()
    second = reader.to_table()
    assert first.num_rows > 0
    assert first.equals(second)


def test_locations_list_twice():
    reader = GribReader(MULTI).with_locations(LOCATIONS)
    first = [m.get_data_with_locations() for m in reader]
    second = [m.get_data_with_locations() for m in reader]
    assert len(first) > 0
    assert all(a.equals(b) for a, b in zip(first, second, strict=True))


# 8. partially consumed first pass


def test_partial_first_pass_then_full_pass():
    reader = GribReader(GEP)
    next(iter(reader))
    assert len(list(reader)) == 85


def test_partial_first_pass_then_full_pass_bytes():
    reader = GribReader.from_bytes(MULTI.read_bytes())
    next(iter(reader))
    assert len(list(reader)) == 12


# 9. non-seekable source (a FIFO)


@pytest.mark.skipif(
    not hasattr(os, "mkfifo"), reason="os.mkfifo is not available on this platform"
)
def test_fifo_second_pass_raises(tmp_path):
    fifo = tmp_path / "pipe.grib"
    os.mkfifo(fifo)
    payload = MULTI.read_bytes()
    errors = []

    def write():
        try:
            with open(fifo, "wb") as out:
                out.write(payload)
        except Exception as exc:  # surfaced below if the write failed
            errors.append(exc)

    writer = threading.Thread(target=write, daemon=True)
    writer.start()
    try:
        reader = GribReader(str(fifo))
        # the first pass reads the pipe once, to its end
        assert len(list(reader)) == 12
        writer.join(timeout=30)
        assert not writer.is_alive(), (
            "writer did not finish: the FIFO was not read to the end"
        )
        assert not errors, errors

        # a second pass would need to rewind a pipe, which it cannot do
        with pytest.raises(gta.GribException, match="not seekable"):
            list(reader)
    finally:
        # unblock the writer if the reader never opened the FIFO
        if writer.is_alive():
            try:
                fd = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
                os.close(fd)
            except OSError:
                pass
            writer.join(timeout=5)


# 10. deprecated with_repeatable_iterator


def test_with_repeatable_iterator_still_works():
    reader = GribReader(MULTI)
    with pytest.warns(DeprecationWarning, match="with_repeatable_iterator"):
        same = reader.with_repeatable_iterator()
    assert same is reader
    assert len(list(reader)) == 12
    assert len(list(reader)) == 12


def test_with_repeatable_iterator_true_is_deprecated_but_harmless():
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        reader = GribReader(MULTI).with_repeatable_iterator(True)
    assert any(issubclass(w.category, DeprecationWarning) for w in caught)
    assert len(list(reader)) == 12
    assert len(list(reader)) == 12


# 11. a pass is its own iterator: iter(pass) carries on, iter(reader) starts again


def _ids(fields):
    return [(f.get_short_name(), f.get_step(), f.level, f.valid_time) for f in fields]


@pytest.mark.parametrize("source", ["file", "bytes"])
def test_a_pass_carries_on_after_the_fields_taken_from_it(source):
    reader = GribReader(MULTI) if source == "file" else GribReader.from_bytes(MULTI.read_bytes())
    everything = _ids(reader)

    it = iter(reader)
    first = next(it)
    rest = list(it)  # iter(it) is it: no rewind

    assert iter(it) is it
    assert len(rest) == 11
    assert _ids([first, *rest]) == everything


def test_skipping_the_first_field_in_a_for_loop():
    reader = GribReader(MULTI)
    it = iter(reader)
    next(it)
    assert sum(1 for _ in it) == 11


def test_each_iter_of_the_reader_is_a_new_pass():
    reader = GribReader(MULTI)
    first, second = iter(reader), iter(reader)
    assert first is not second
    assert len(list(second)) == 12


def test_an_abandoned_pass_raises_instead_of_reading_another_pass():
    reader = GribReader(MULTI)
    old = iter(reader)
    next(old)
    assert len(list(reader)) == 12  # a new pass rewinds the reader
    with pytest.raises(RuntimeError, match="abandoned"):
        next(old)


def test_a_finished_pass_stays_finished():
    reader = GribReader(MULTI)
    it = iter(reader)
    assert len(list(it)) == 12
    assert list(it) == []
    assert len(list(reader)) == 12


def test_next_of_the_reader_is_deprecated_and_continues_its_pass():
    reader = GribReader(MULTI)
    everything = _ids(reader)
    with pytest.warns(DeprecationWarning):
        taken = [next(reader) for _ in range(12)]
    assert _ids(taken) == everything
    with pytest.warns(DeprecationWarning), pytest.raises(StopIteration):
        next(reader)


def test_a_pass_with_derived_fields_carries_on():
    reader = GribReader(ECMWF).with_derived(gta.deaccumulated("tp"))

    def ids(fields):
        return [(type(f).__name__, f.variable, f.step, f.valid_time) for f in fields]

    everything = ids(reader)
    assert any(name == "DerivedField" for name, *_ in everything)
    it = iter(reader)
    first = next(it)
    assert ids([first, *it]) == everything
