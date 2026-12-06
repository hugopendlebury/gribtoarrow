import gc

import pytest

import gribtoarrow
from gribtoarrow import GribException, GribReader

GEP = "gep01.t00z.pgrb2a.0p50.f003"
MIXED = "multi_version_multi_grids.grib"


def describe(message):
    return (
        message.get_grib_message_id(),
        message.get_short_name(),
        message.get_edition_number(),
        message.get_step(),
        message.get_date(),
    )


class TestFromBytes:
    def test_whole_file_equals_file_reader(self, resource):
        path = resource / MIXED
        from_file = list(GribReader(path))
        from_memory = list(GribReader.from_bytes(path.read_bytes()))
        assert len(from_file) == len(from_memory) > 1
        for a, b in zip(from_file, from_memory):
            assert describe(a) == describe(b)
            assert a.get_data().equals(b.get_data())

    def test_large_file_equals_file_reader(self, resource):
        path = resource / GEP
        from_memory = GribReader.from_bytes(path.read_bytes())
        count = 0
        for a, b in zip(GribReader(path), from_memory):
            assert describe(a) == describe(b)
            if count < 3:
                assert a.get_data().equals(b.get_data())
            count += 1
        assert count == 85

    def test_mixed_grib1_and_grib2(self, resource):
        editions = {m.get_edition_number() for m in GribReader.from_bytes((resource / MIXED).read_bytes())}
        assert editions == {1, 2}

    @pytest.mark.parametrize("wrap", [bytes, bytearray, memoryview, lambda b: memoryview(bytearray(b))])
    def test_buffer_types(self, resource, wrap):
        raw = (resource / "missing_values.grib").read_bytes()
        expected = [m.get_data() for m in GribReader(resource / "missing_values.grib")]
        got = [m.get_data() for m in GribReader.from_bytes(wrap(raw))]
        assert len(got) == len(expected)
        assert all(a.equals(b) for a, b in zip(expected, got))

    def test_numpy_style_buffer(self, resource):
        pytest.importorskip("numpy")
        import numpy as np

        raw = (resource / "missing_values.grib").read_bytes()
        assert len(list(GribReader.from_bytes(np.frombuffer(raw, dtype=np.uint8)))) >= 1

    def test_with_locations_and_caches(self, resource):
        path = resource / "norway.grb"
        locations = {"lat": [60.0, 63.4], "lon": [10.7, 10.4], "name": ["Oslo", "Trondheim"]}
        expected = [m.get_data_with_locations() for m in GribReader(path).with_locations(locations)]
        reader = GribReader.from_bytes(path.read_bytes()).with_locations(locations)
        got = [m.get_data_with_locations() for m in reader]
        assert len(got) == len(expected)
        assert all(a.equals(b) for a, b in zip(expected, got))
        assert "name" in got[0].column_names

    def test_conversions(self, resource):
        path = resource / "ecmwfaifs0h.grib"
        first = next(iter(GribReader(path)))
        conversions = {
            "parameterId": [first.get_parameter_id()],
            "addition_value": [None],
            "subtraction_value": [273.15],
            "multiplication_value": [None],
            "division_value": [None],
            "ceiling_value": [None],
        }
        expected = next(iter(GribReader(path).with_conversions(conversions))).get_data()
        got = next(iter(GribReader.from_bytes(path.read_bytes()).with_conversions(conversions))).get_data()
        assert expected.equals(got)

    def test_repeatable_iterator(self, resource):
        reader = GribReader.from_bytes((resource / MIXED).read_bytes()).with_repeatable_iterator()
        first = [describe(m) for m in reader]
        second = [describe(m) for m in reader]
        assert first == second
        assert len(first) == 12
        assert [d[0] for d in second] == list(range(12))

    def test_arrow_c_stream(self, resource):
        import pyarrow as pa

        raw = (resource / "ecmwfaifs0h.grib").read_bytes()
        message = next(iter(GribReader.from_bytes(raw)))
        assert pa.table(message).equals(next(iter(GribReader(resource / "ecmwfaifs0h.grib"))).get_data())

    def test_message_outlives_reader_and_bytes(self, resource):
        raw = bytearray((resource / "ecmwfaifs0h.grib").read_bytes())
        expected = next(iter(GribReader(resource / "ecmwfaifs0h.grib"))).get_data()
        message = next(iter(GribReader.from_bytes(raw)))
        # scribble over and free the source, the message owns its data
        raw[:] = b"\xff" * len(raw)
        del raw
        gc.collect()
        assert message.get_short_name()
        assert message.get_data().equals(expected)

    def test_source_is_copied_so_it_can_be_resized(self, resource):
        raw = bytearray((resource / "missing_values.grib").read_bytes())
        reader = GribReader.from_bytes(raw)
        raw.extend(b"x" * 10_000)  # would raise BufferError if the reader held an export
        raw.clear()
        assert len(list(reader)) >= 1

    def test_message_id_and_repr(self, resource):
        reader = GribReader.from_bytes((resource / MIXED).read_bytes())
        assert [m.get_grib_message_id() for m in reader] == list(range(12))
        assert "GribReader" in repr(reader)

    def test_concatenated_files(self, resource):
        a = (resource / "missing_values.grib").read_bytes()
        b = (resource / "ecmwfaifs0h.grib").read_bytes()
        n = len(list(GribReader.from_bytes(a))) + len(list(GribReader.from_bytes(b)))
        assert len(list(GribReader.from_bytes(a + b))) == n

    @pytest.mark.parametrize("data", [b"", bytearray(), memoryview(b"")])
    def test_empty(self, data):
        with pytest.raises(GribException, match="empty"):
            GribReader.from_bytes(data)

    @pytest.mark.parametrize("data", [b"not a grib file at all" * 50, b"GRIB" + bytes(40), b"GRIB"])
    def test_garbage(self, data):
        with pytest.raises(GribException):
            list(GribReader.from_bytes(data))

    def test_truncated_message(self, resource):
        raw = (resource / "ecmwfaifs0h.grib").read_bytes()
        with pytest.raises(GribException):
            list(GribReader.from_bytes(raw[: len(raw) // 2]))

    def test_non_buffer(self):
        with pytest.raises(TypeError):
            GribReader.from_bytes(12345)

    def test_exported_name(self):
        assert hasattr(gribtoarrow.GribReader, "from_bytes")
