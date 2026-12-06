import threading

import pytest
from rangeserver import RangeServer

from gribtoarrow import RangeRequestError, _open
from gribtoarrow._stores import (
    FsspecStore,
    HttpStore,
    LocalStore,
    Store,
    _anonymous_https_url,
    _parse_gcs_listing,
    _parse_s3_listing,
    open_store,
)

DATA = bytes(range(256)) * 40  # 10240 bytes
FILES = {"/z/.zmetadata": b'{"a": 1}', "/z/t/0.0": DATA, "/z/t/c/0/1": DATA[::-1], "/z/empty": b""}


@pytest.fixture()
def server():
    with RangeServer(dict(FILES)) as s:
        yield s


@pytest.fixture()
def http(server):
    return HttpStore(server.base + "/z", backoff=0.01)


@pytest.fixture()
def local(tmp_path):
    for path, data in FILES.items():
        target = tmp_path / path.removeprefix("/z/")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
    return LocalStore(tmp_path)


@pytest.fixture(params=["http", "local"])
def store(request):
    return request.getfixturevalue(request.param)


class TestCommon:
    def test_protocol(self, store):
        assert isinstance(store, Store)

    def test_get_and_missing(self, store):
        assert store.get(".zmetadata") == b'{"a": 1}'
        assert store.get("t/0.0") == DATA
        assert store.get("nope/0.0") is None
        assert store.stats.not_found == 1

    def test_nested_keys_both_separators(self, store):
        assert store.get("t/c/0/1") == DATA[::-1]
        assert store.get("t/0.0") == DATA

    def test_ranges(self, store):
        assert store.get_range("t/0.0", 10, 5) == DATA[10:15]
        assert store.get_range("t/0.0", 10000) == DATA[10000:]
        assert store.get_range("t/0.0", 5, 0) == b""

    def test_suffix_range(self, store):
        assert store.get_range("t/0.0", -100) == DATA[-100:]
        assert store.get_range("t/0.0", -999999) == DATA

    def test_range_past_end(self, store):
        assert store.get_range("t/0.0", 20000, 10) == b""

    def test_range_missing_key(self, store):
        with pytest.raises(FileNotFoundError):
            store.get_range("nope", 0, 4)

    def test_size(self, store):
        assert store.size("t/0.0") == len(DATA)
        assert store.size("empty") == 0
        assert store.size("nope") is None

    def test_get_many_order_and_missing(self, store):
        requests = [
            ("t/0.0", 100, 10),
            ("nope", 0, 4),
            (".zmetadata", None, None),
            ("t/0.0", -8, None),
            ("t/c/0/1", 0, 3),
        ]
        out = store.get_many(requests)
        assert out == [DATA[100:110], None, b'{"a": 1}', DATA[-8:], DATA[::-1][:3]]

    def test_get_many_empty_and_zero_length(self, store):
        assert store.get_many([]) == []
        assert store.get_many([("t/0.0", 4, 0)]) == [b""]

    def test_get_many_overlapping_and_duplicates(self, store):
        out = store.get_many([("t/0.0", 0, 100), ("t/0.0", 50, 100), ("t/0.0", 0, 100)])
        assert out == [DATA[0:100], DATA[50:150], DATA[0:100]]

    def test_concurrent_callers(self, store):
        errors = []

        def work(i):
            try:
                for _ in range(10):
                    out = store.get_many([("t/0.0", i * 10, 10), ("t/0.0", 5000 + i, 20)])
                    assert out == [DATA[i * 10 : i * 10 + 10], DATA[5000 + i : 5020 + i]]
            except Exception as e:  # noqa: BLE001
                errors.append(e)

        threads = [threading.Thread(target=work, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert not errors


class TestHttp:
    def test_stats_count_requests_and_bytes(self, http):
        http.get_range("t/0.0", 0, 100)
        http.get_range("t/0.0", -50)
        assert http.stats.requests == 2
        assert http.stats.bytes == 150
        http.stats.reset()
        assert (http.stats.requests, http.stats.bytes) == (0, 0)

    def test_range_headers(self, http, server):
        http.get_range("t/0.0", 10, 5)
        http.get_range("t/0.0", -7)
        http.get_range("t/0.0", 3)
        assert server.ranged("/z/t/0.0") == ["bytes=10-14", "bytes=-7", "bytes=3-"]

    def test_size_is_a_head_request(self, http, server):
        assert http.size("t/0.0") == len(DATA)
        assert server.requests == [("/z/t/0.0", "HEAD")]
        assert http.stats.bytes == 0

    def test_nearby_ranges_are_merged(self, http, server):
        out = http.get_many([("t/0.0", 0, 100), ("t/0.0", 200, 100), ("t/0.0", 100, 50), ("t/0.0", 90000, 10)])
        assert out == [DATA[0:100], DATA[200:300], DATA[100:150], DATA[90000:90010]]
        # 90000 is past the end of the 10240 byte object: a separate request answered 416
        assert sorted(server.ranged("/z/t/0.0")) == ["bytes=0-299", "bytes=90000-90009"]
        assert http.stats.bytes == 300

    def test_gap_is_configurable(self, server):
        store = HttpStore(server.base + "/z", merge_gap=0)
        store.get_many([("t/0.0", 0, 100), ("t/0.0", 200, 100), ("t/0.0", 100, 100)])
        assert server.ranged("/z/t/0.0") == ["bytes=0-299"]  # touching ranges still merge
        server.requests.clear()
        store.get_many([("t/0.0", 0, 100), ("t/0.0", 200, 100)])
        assert sorted(server.ranged("/z/t/0.0")) == ["bytes=0-99", "bytes=200-299"]

    def test_far_ranges_are_not_merged(self, http, server):
        http.get_many([("t/0.0", 0, 10), ("t/0.0", 9000, 10)])
        server.requests.clear()
        wide = HttpStore(server.base + "/z", merge_gap=1000)
        wide.get_many([("t/0.0", 0, 10), ("t/0.0", 500, 10), ("t/0.0", 9000, 10)])
        assert sorted(server.ranged("/z/t/0.0")) == ["bytes=0-509", "bytes=9000-9009"]

    def test_merged_missing_key_is_none(self, http):
        assert http.get_many([("nope", 0, 10), ("nope", 5, 10)]) == [None, None]

    def test_server_without_range_support(self):
        with RangeServer(dict(FILES), honour_ranges=False) as s:
            store = HttpStore(s.base + "/z")
            assert store.get_range("t/0.0", 10, 5) == DATA[10:15]
            assert store.get_range("t/0.0", -9) == DATA[-9:]
            assert store.get_range("t/0.0", 10000) == DATA[10000:]
            assert store.get_many([("t/0.0", 1, 2), ("t/0.0", 7000, 3)]) == [DATA[1:3], DATA[7000:7003]]

    def test_416_is_empty(self, http):
        assert http.get_range("t/0.0", 10**6, 5) == b""

    def test_retry_on_503(self):
        with RangeServer(dict(FILES), fail_first=2) as s:
            store = HttpStore(s.base + "/z", retries=3, backoff=0.01)
            assert store.get_range("t/0.0", 0, 4) == DATA[:4]
            assert store.stats.requests == 3

    def test_gives_up_after_retries(self):
        with RangeServer(dict(FILES), fail_first=10) as s:
            store = HttpStore(s.base + "/z", retries=2, backoff=0.01)
            with pytest.raises(RangeRequestError, match="giving up"):
                store.get("t/0.0")
            assert store.stats.requests == 3

    def test_http_needs_http_url(self):
        with pytest.raises(ValueError):
            HttpStore("ftp://example.org/x")

    def test_list_not_supported_on_plain_servers(self, http):
        with pytest.raises(NotImplementedError):
            http.list_prefix("t/")


class TestLocal:
    def test_list_prefix(self, local):
        assert local.list_prefix("") == [".zmetadata", "empty", "t/0.0", "t/c/0/1"]
        assert local.list_prefix("t/") == ["t/0.0", "t/c/0/1"]
        assert local.list_prefix("t/c") == ["t/c/0/1"]
        assert local.list_prefix("zzz/") == []

    def test_stats(self, local):
        local.get("t/0.0")
        local.get("nope")
        local.get_range("t/0.0", 0, 10)
        assert (local.stats.requests, local.stats.bytes, local.stats.not_found) == (3, len(DATA) + 10, 1)

    def test_directory_is_missing(self, local):
        assert local.get("t") is None
        assert local.size("t/0.0/x") is None

    def test_no_path_traversal(self, local):
        with pytest.raises(ValueError):
            local.get("../x")


class TestListingParsers:
    def test_s3(self):
        xml = (
            b'<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>true</IsTruncated>'
            b"<NextContinuationToken>tok</NextContinuationToken><Contents><Key>a/b</Key></Contents>"
            b"<Contents><Key>a/c</Key></Contents></ListBucketResult>"
        )
        assert _parse_s3_listing(xml) == (["a/b", "a/c"], "tok")

    def test_gcs(self):
        body = b'{"items": [{"name": "a/b"}, {"name": "a/c"}], "nextPageToken": "n"}'
        assert _parse_gcs_listing(body) == (["a/b", "a/c"], "n")
        assert _parse_gcs_listing(b"{}") == ([], None)

    def test_listing_endpoints(self):
        assert HttpStore("https://storage.googleapis.com/bkt/dir/x.zarr")._listing() == ("gcs", "bkt", "dir/x.zarr")
        assert HttpStore("https://bkt.s3.amazonaws.com/dir")._listing() == ("s3", "bkt", "dir")


class TestOpenStore:
    def test_local(self, tmp_path):
        assert isinstance(open_store(tmp_path), LocalStore)
        assert isinstance(open_store(str(tmp_path)), LocalStore)
        assert isinstance(open_store(f"file://{tmp_path}"), LocalStore)

    def test_http(self, server):
        store = open_store(server.base + "/z")
        assert isinstance(store, HttpStore)
        assert store.get(".zmetadata") == b'{"a": 1}'

    @pytest.mark.parametrize(
        ("url", "expected"),
        [
            ("gs://bkt/a/b.zarr", "https://storage.googleapis.com/bkt/a/b.zarr"),
            ("s3://bkt/a/b.zarr", "https://bkt.s3.amazonaws.com/a/b.zarr"),
        ],
    )
    def test_anonymous_mapping(self, url, expected):
        assert _anonymous_https_url(url) == expected
        assert open_store(url).base_url == expected
        assert _open._anonymous_https_url is _anonymous_https_url

    def test_unsupported_scheme(self):
        with pytest.raises(ValueError):
            open_store("ftp://x/y")

    def test_storage_options_use_fsspec(self, tmp_path):
        fsspec = pytest.importorskip("fsspec")
        store = open_store(f"file://{tmp_path}", {"auto_mkdir": False})
        assert isinstance(store, FsspecStore)
        (tmp_path / "a").mkdir()
        (tmp_path / "a" / "k").write_bytes(DATA)
        assert store.get("a/k") == DATA
        assert store.get("a/zz") is None
        assert store.get_range("a/k", -10) == DATA[-10:]
        assert store.get_many([("a/k", 0, 4), ("a/k", 10, 4), ("a/zz", 0, 1)]) == [DATA[:4], DATA[10:14], None]
        assert store.size("a/k") == len(DATA)
        assert store.list_prefix("a/") == ["a/k"]
        assert isinstance(FsspecStore(fsspec.filesystem("file"), str(tmp_path)), Store)


@pytest.mark.network
def test_arco_era5_zmetadata():
    store = open_store("gs://gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3")
    assert store.get_range(".zmetadata", 0, 1) == b"{"
    document = store.get(".zmetadata")
    assert document is not None and b"metadata" in document
    assert store.get("definitely/not/there") is None
