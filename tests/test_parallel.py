"""Parallel decoding: GribReader.map / to_table and concurrent use of the messages of one reader."""
import random
import threading
import time

import polars as pl
import pyarrow as pa
import pytest

from gribtoarrow import GribReader

WORKERS = [1, 2, 8]

# Spread over the US, Europe and Norway so every test file has some locations inside its grids
LOCATIONS = pl.DataFrame({
    "name": ["Kansas", "Denver", "Los Angeles", "Dallas", "London", "Oslo", "Bergen", "Canary Wharf", "Manchester",
             "Tokyo", "Sydney", "Mexico City"],
    "lat": [39.0, 39.74, 34.05, 32.78, 51.5, 59.91, 60.39, 51.5054, 53.4808, 35.7, -33.9, 19.4],
    "lon": [-98.0, -104.99, -118.24, -96.8, -0.1, 10.75, 5.32, -0.027176, 2.2426, 139.7, 151.2, -99.1],
}).to_arrow()

LOCATION_FILES = [
    "lambert_small.grib2",
    "lambert_mixed_regular.grib",
    "other_grids_small.grib2",
    "multi_version_multi_grids.grib",
    "gep01.t00z.pgrb2a.0p50.f003",
]


def _same(a, b):
    assert pl.from_arrow(a).equals(pl.from_arrow(b))


def _reader(resource, name, locations=False):
    reader = GribReader(str(resource / name))
    return reader.with_locations(LOCATIONS) if locations else reader


class TestMap:
    @pytest.mark.parametrize("workers", WORKERS)
    def test_get_data_matches_sequential(self, resource, workers):
        path = str(resource / "gep01.t00z.pgrb2a.0p50.f003")
        expected = [m.get_data() for m in GribReader(path)]
        got = list(GribReader(path).map(lambda m: m.get_data(), max_workers=workers))
        assert len(got) == len(expected) > 1
        for a, b in zip(got, expected):
            _same(a, b)

    @pytest.mark.parametrize("workers", WORKERS)
    @pytest.mark.parametrize("name", LOCATION_FILES)
    def test_locations_match_sequential(self, resource, name, workers):
        expected = [m.get_data_with_locations() for m in _reader(resource, name, True)]
        got = list(_reader(resource, name, True).map(lambda m: m.get_data_with_locations(), max_workers=workers))
        assert len(got) == len(expected) > 0
        assert sum(t.num_rows for t in got) > 0
        for a, b in zip(got, expected):
            _same(a, b)

    @pytest.mark.parametrize("workers", WORKERS)
    def test_conversions_match_sequential(self, resource, workers):
        floats = ["addition_value", "subtraction_value", "multiplication_value", "division_value", "ceiling_value"]
        conversions = pl.DataFrame({
            "parameterId": [130, 157],
            "addition_value": [None, None],
            "subtraction_value": [273.15, None],
            "multiplication_value": [None, None],
            "division_value": [None, 100.0],
            "ceiling_value": [None, None],
        }, schema_overrides={c: pl.Float64 for c in floats}).to_arrow()

        def reader():
            return GribReader(str(resource / "gep01.t00z.pgrb2a.0p50.f003")).with_locations(LOCATIONS).with_conversions(conversions)

        expected = [m.get_data_with_locations() for m in reader()]
        got = list(reader().map(lambda m: m.get_data_with_locations(), max_workers=workers))
        assert len(got) == len(expected)
        for a, b in zip(got, expected):
            _same(a, b)
        # the conversion really was applied
        assert any(m.get_parameter_id() == 130 for m in reader())

    def test_ordered_and_unordered(self, resource):
        path = str(resource / "gep01.t00z.pgrb2a.0p50.f003")
        ids = [m.get_grib_message_id() for m in GribReader(path)]

        def slow_first(message):
            # earlier messages take longer, so completion order is the reverse of file order
            time.sleep(max(0.0, 0.06 - 0.01 * message.get_grib_message_id()))
            return message.get_grib_message_id()

        assert list(GribReader(path).map(slow_first, max_workers=4, ordered=True)) == ids
        unordered = list(GribReader(path).map(slow_first, max_workers=4, ordered=False, prefetch=len(ids)))
        assert sorted(unordered) == ids
        assert unordered != ids

    def test_exception_propagates(self, resource):
        def boom(message):
            if message.get_grib_message_id() == 3:
                raise RuntimeError("boom 3")
            return message.get_grib_message_id()

        before = threading.active_count()
        for ordered in (True, False):
            with pytest.raises(RuntimeError, match="boom 3"):
                list(GribReader(str(resource / "gep01.t00z.pgrb2a.0p50.f003")).map(boom, max_workers=4, ordered=ordered))
        assert threading.active_count() == before

    def test_early_break_does_not_leak_threads(self, resource):
        before = threading.active_count()
        started = []

        def work(message):
            started.append(message.get_grib_message_id())
            time.sleep(0.01)
            return message.get_grib_message_id()

        path = str(resource / "gep01.t00z.pgrb2a.0p50.f003")
        total = sum(1 for _ in GribReader(path))
        results = GribReader(path).map(work, max_workers=2)
        for result in results:
            if result == 2:
                break
        results.close()  # type: ignore[attr-defined]
        assert threading.active_count() == before
        # bounded: nowhere near every message was started
        assert len(started) < total
        # a dropped generator cleans up as well
        results = GribReader(path).map(work, max_workers=2)
        next(results)
        del results
        assert threading.active_count() == before

    def test_invalid_arguments(self, resource):
        reader = GribReader(str(resource / "gep01.t00z.pgrb2a.0p50.f003"))
        with pytest.raises(ValueError):
            reader.map(lambda m: m, max_workers=0)
        with pytest.raises(ValueError):
            reader.map(lambda m: m, prefetch=0)

    def test_repeatable_reader(self, resource):
        reader = GribReader(str(resource / "gep01.t00z.pgrb2a.0p50.f003")).with_repeatable_iterator()
        first = list(reader.map(lambda m: m.get_grib_message_id(), max_workers=2))
        assert first == list(reader.map(lambda m: m.get_grib_message_id(), max_workers=2))


class TestToTable:
    @pytest.mark.parametrize("workers", WORKERS)
    def test_data(self, resource, workers):
        path = str(resource / "lambert_mixed_regular.grib")
        table = GribReader(path).to_table(max_workers=workers)
        sequential = list(GribReader(path))
        assert table.num_rows == sum(m.get_data().num_rows for m in sequential)
        ids = ["message_id", "shortName", "parameterId", "step", "startStep", "level", "typeOfLevel", "datetime"]
        assert table.column_names[:8] == ids
        df = pl.from_arrow(table)
        assert df["message_id"].unique(maintain_order=True).to_list() == [m.get_grib_message_id() for m in sequential]
        first = df.filter(pl.col("message_id") == sequential[0].get_grib_message_id())
        assert first["shortName"][0] == sequential[0].get_short_name()
        assert first["parameterId"][0] == sequential[0].get_parameter_id()
        assert first["datetime"][0] == sequential[0].get_obs_date()
        _same(table.select(table.column_names[8:]).slice(0, first.height), sequential[0].get_data())

    @pytest.mark.parametrize("workers", WORKERS)
    def test_locations(self, resource, workers):
        name = "multi_version_multi_grids.grib"
        table = _reader(resource, name, True).to_table(max_workers=workers)
        expected = pa.concat_tables([m.get_data_with_locations() for m in _reader(resource, name, True)])
        assert table.num_rows == expected.num_rows > 0
        assert table.column_names[:6] == ["message_id", "shortName", "step", "startStep", "level", "typeOfLevel"]
        # the identifying columns come first, the rest is get_data_with_locations
        _same(table.select(expected.column_names), expected)
        assert table.column_names.count("parameterId") == 1

    def test_with_locations_false_ignores_locations(self, resource):
        reader = _reader(resource, "lambert_small.grib2", True)
        table = reader.to_table(max_workers=2, with_locations=False)
        assert "distance" not in table.column_names


class TestConcurrentMessages:
    @pytest.mark.parametrize("name", ["multi_version_multi_grids.grib", "lambert_mixed_regular.grib",
                                      "other_grids_small.grib2"])
    def test_hammer_cold_cache(self, resource, name):
        sequential_reader = _reader(resource, name, True)
        expected = [m.get_data_with_locations() for m in sequential_reader]
        grids = sequential_reader._core.locationCacheSize()
        assert grids >= 2

        for _ in range(3):
            reader = _reader(resource, name, True)
            messages = list(reader)  # one thread iterates, many decode
            assert reader._core.locationCacheSize() == 0
            threads = 16
            barrier = threading.Barrier(threads)
            results: list[dict[int, pa.Table]] = [{} for _ in range(threads)]
            errors: list[BaseException] = []

            def run(k: int) -> None:
                order = list(range(len(messages)))
                random.Random(k).shuffle(order)
                try:
                    barrier.wait()
                    for i in order:
                        results[k][i] = messages[i].get_data_with_locations()
                except BaseException as e:  # noqa: BLE001
                    errors.append(e)

            pool = [threading.Thread(target=run, args=(k,)) for k in range(threads)]
            for t in pool:
                t.start()
            for t in pool:
                t.join()
            assert not errors
            for got in results:
                assert len(got) == len(expected)
                for i, table in got.items():
                    _same(table, expected[i])
            assert reader._core.locationCacheSize() == grids

    def test_decode_while_iterating(self, resource):
        path = "multi_version_multi_grids.grib"
        expected = [m.get_data_with_locations() for m in _reader(resource, path, True)]
        reader = _reader(resource, path, True)
        done: dict[int, pa.Table] = {}
        workers = []

        def decode(i: int, message) -> None:
            done[i] = message.get_data_with_locations()

        for i, message in enumerate(reader):
            t = threading.Thread(target=decode, args=(i, message))
            t.start()
            workers.append(t)
        for t in workers:
            t.join()
        assert len(done) == len(expected)
        for i, table in done.items():
            _same(table, expected[i])


class TestSharedGeometry:
    @pytest.mark.parametrize("name", [
        "lambert_small.grib2", "lambert_mixed_regular.grib", "other_grids_small.grib2",
        "multi_version_multi_grids.grib", "gep01.t00z.pgrb2a.0p50.f003", "meps_weatherapi_sorlandet.grb",
        "norkyst800m_weatherapi_west_norway.grb", "missing_values.grib",
    ])
    def test_get_data_matches_cold_decode(self, resource, name):
        """Messages after the first with a grid reuse its coordinates: same table as a cold reader per message."""
        warm = []
        for i, message in enumerate(GribReader(str(resource / name))):
            if i == 8:
                break
            warm.append(message.get_data())
        for i, table in enumerate(warm):
            cold = GribReader(str(resource / name))
            for j, message in enumerate(cold):
                if j == i:
                    _same(table, message.get_data())
                    break
