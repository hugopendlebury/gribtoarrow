import io
from pathlib import Path

import pytest
from rangeserver import RangeServer, make_idx, message_ranges

from gribtoarrow import GribReader, RangeRequestError, read_index
from gribtoarrow._remote import fetch_ranges, merge_ranges

GEP = "gep01.t00z.pgrb2a.0p50.f003"


def describe(message):
    return (message.get_short_name(), message.get_step(), message.get_numeric_parameter_or_default("level", -1))


@pytest.fixture(scope="module")
def gep():
    path = Path(__file__).resolve().parent / GEP
    data = path.read_bytes()
    idx = make_idx(path)
    return path, data, idx


@pytest.fixture()
def server(gep):
    _, data, idx = gep
    with RangeServer({"/gep.grib2": data, "/gep.grib2.idx": idx.encode()}) as s:
        yield s


def read_file_messages(path, numbers):
    wanted = set(numbers)
    return [m for i, m in enumerate(GribReader(path), start=1) if i in wanted]


class TestMerge:
    def test_adjacent_and_overlapping_are_merged(self):
        assert merge_ranges([(0, 10), (10, 5), (15, 5)]) == [(0, 20)]
        assert merge_ranges([(0, 10), (5, 10)]) == [(0, 15)]

    def test_gaps_are_kept_and_sorted(self):
        assert merge_ranges([(100, 10), (0, 10), (10, 10)]) == [(0, 20), (100, 10)]

    def test_open_ended(self):
        assert merge_ranges([(50, None), (0, 10), (60, 5)]) == [(0, 10), (50, None)]

    def test_message_ranges_helper_matches_file(self, gep):
        _, data, _ = gep
        ranges = message_ranges(data)
        assert len(ranges) == 85 and sum(n for _, n in ranges) == len(data)


class TestFromRangesLocal:
    def test_path_and_order(self, gep):
        path, data, _ = gep
        ranges = message_ranges(data)
        picked = [ranges[10], ranges[2], ranges[40]]
        reader = GribReader.from_ranges(path, picked)
        expected = [read_file_messages(path, [n])[0] for n in (11, 3, 41)]
        got = list(reader)
        assert [describe(m) for m in got] == [describe(m) for m in expected]
        assert got[0].get_data().equals(expected[0].get_data())

    def test_file_object(self, gep):
        path, data, _ = gep
        ranges = message_ranges(data)[5:8]
        got = list(GribReader.from_ranges(io.BytesIO(data), ranges))
        assert [describe(m) for m in got] == [describe(m) for m in read_file_messages(path, [6, 7, 8])]

    def test_open_ended_last_range(self, gep):
        path, data, _ = gep
        offset, _ = message_ranges(data)[-1]
        got = list(GribReader.from_ranges(path, [(offset, None)]))
        assert len(got) == 1

    def test_invalid_ranges(self, gep):
        path, _, _ = gep
        with pytest.raises(ValueError):
            GribReader.from_ranges(path, [(-1, 10)])
        with pytest.raises(ValueError):
            GribReader.from_ranges(path, [(0, 0)])

    def test_short_read_is_an_error(self, gep):
        path, data, _ = gep
        with pytest.raises(RangeRequestError, match="expected"):
            fetch_ranges(path, [(len(data) - 10, 100)])


class TestFromUrl:
    def test_selected_messages_equal_filtering_the_file(self, gep, server):
        path, _, _ = gep
        reader = GribReader.from_url(server.base + "/gep.grib2", where=lambda row: row["message"] in (4, 5, 30, 70))
        got = list(reader)
        expected = read_file_messages(path, [4, 5, 30, 70])
        assert [describe(m) for m in got] == [describe(m) for m in expected]
        for a, b in zip(got, expected):
            assert a.get_data().equals(b.get_data())

    def test_only_selected_ranges_are_fetched_and_adjacent_merged(self, gep, server):
        _, data, _ = gep
        ranges = message_ranges(data)
        GribReader.from_url(server.base + "/gep.grib2", where=lambda row: row["message"] in (4, 5, 6, 30, 70))
        headers = server.ranged("/gep.grib2")
        # 4-6 are adjacent so are one request, 30 and 70 are separate
        assert len(headers) == 3
        wanted = {
            f"bytes={ranges[3][0]}-{ranges[5][0] + ranges[5][1] - 1}",
            f"bytes={ranges[29][0]}-{ranges[29][0] + ranges[29][1] - 1}",
            f"bytes={ranges[69][0]}-{ranges[69][0] + ranges[69][1] - 1}",
        }
        assert set(headers) == wanted
        # nothing but the index and ranged GETs: the whole file is never requested
        assert [p for p, h in server.requests if h is None] == ["/gep.grib2.idx"]

    def test_message_order_follows_the_index(self, gep, server):
        path, _, _ = gep
        # the index is in file order, so a reversed index table gives reversed messages
        table = read_index(gep[2])
        selected = table.take([40, 3, 20])
        got = list(GribReader.from_url(server.base + "/gep.grib2", index=selected))
        expected = [read_file_messages(path, [n])[0] for n in (41, 4, 21)]
        assert [describe(m) for m in got] == [describe(m) for m in expected]

    def test_where_dict(self, gep, server):
        path, _, idx = gep
        table = read_index(idx)
        first = table.to_pylist()[0]
        reader = GribReader.from_url(
            server.base + "/gep.grib2", where={"variable": first["variable"], "level": first["level"]}
        )
        rows = [r for r in table.to_pylist() if r["variable"] == first["variable"] and r["level"] == first["level"]]
        assert [m.get_grib_message_id() for m in reader] == list(range(len(rows)))
        assert describe(next(iter(GribReader.from_url(server.base + "/gep.grib2", where={"message": 1})))) == describe(
            next(iter(GribReader(path)))
        )

    def test_where_dict_with_lists(self, gep, server):
        idx = read_index(gep[2])
        variables = sorted(set(idx["variable"].to_pylist()))[:2]
        expected = [r["message"] for r in idx.to_pylist() if r["variable"] in variables]
        reader = GribReader.from_url(server.base + "/gep.grib2", where={"variable": variables})
        assert len(list(reader)) == len(expected)

    def test_where_regex(self, gep, server):
        path, _, idx = gep
        first = read_index(idx).to_pylist()[3]
        pattern = rf"^{first['message']}:"
        got = list(GribReader.from_url(server.base + "/gep.grib2", where=pattern))
        assert [describe(m) for m in got] == [describe(m) for m in read_file_messages(path, [first["message"]])]

    def test_no_where_reads_everything_with_one_merged_request(self, gep, server):
        path, _, _ = gep
        reader = GribReader.from_url(server.base + "/gep.grib2")
        assert len(server.ranged("/gep.grib2")) == 1  # everything is adjacent (the last range is open ended)
        assert sum(1 for _ in reader) == 85
        assert next(iter(reader.with_repeatable_iterator())).get_data().equals(next(iter(GribReader(path))).get_data())

    def test_explicit_index_url_and_path(self, gep, server, tmp_path):
        idx_file = tmp_path / "my.idx"
        idx_file.write_text(gep[2])
        for index in (server.base + "/gep.grib2.idx", str(idx_file), idx_file):
            reader = GribReader.from_url(server.base + "/gep.grib2", index=index, where=r"^7:")
            assert len(list(reader)) == 1

    def test_local_path_with_index(self, gep, tmp_path):
        path, _, idx = gep
        (tmp_path / "copy.grib2.idx").write_text(idx)
        reader = GribReader.from_url(path, index=tmp_path / "copy.grib2.idx", where=r"^3:")
        assert [describe(m) for m in reader] == [describe(m) for m in read_file_messages(path, [3])]

    def test_max_workers_one(self, gep, server):
        got = list(GribReader.from_url(server.base + "/gep.grib2", where=r"^(2|9):", max_workers=1))
        assert len(got) == 2

    def test_no_match(self, server):
        with pytest.raises(ValueError, match="No index row"):
            GribReader.from_url(server.base + "/gep.grib2", where={"variable": "NOPE"})

    def test_missing_index_is_a_clear_error(self, gep):
        with RangeServer({"/gep.grib2": gep[1]}) as s:
            with pytest.raises(OSError, match="Unable to find an index"):
                GribReader.from_url(s.base + "/gep.grib2")

    def test_404_on_grib(self, gep):
        with RangeServer({"/other.idx": gep[2].encode()}) as s:
            with pytest.raises(RangeRequestError, match="404"):
                GribReader.from_url(s.base + "/missing.grib2", index=s.base + "/other.idx", where=r"^1:")

    def test_200_instead_of_206_is_an_error(self, gep):
        with RangeServer({"/gep.grib2": gep[1], "/gep.grib2.idx": gep[2].encode()}, honour_ranges=False) as s:
            # the index is a plain GET so it works, the ranged fetch must be rejected
            with pytest.raises(RangeRequestError, match="206"):
                GribReader.from_url(s.base + "/gep.grib2", where=r"^1:")

    def test_ranges_directly_over_http(self, gep, server):
        path, data, _ = gep
        ranges = message_ranges(data)
        reader = GribReader.from_ranges(server.base + "/gep.grib2", [ranges[0], ranges[84]])
        assert [describe(m) for m in reader] == [describe(m) for m in read_file_messages(path, [1, 85])]

    def test_with_locations_on_remote_selection(self, gep, server):
        path, _, _ = gep
        locations = {"lat": [51.5], "lon": [-0.1]}
        remote = GribReader.from_url(server.base + "/gep.grib2", where=r"^(1|2):").with_locations(locations)
        local = GribReader(path).with_locations(locations)
        for a, b in zip(remote, local):
            assert a.get_data_with_locations().equals(b.get_data_with_locations())
