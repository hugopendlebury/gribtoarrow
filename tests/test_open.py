import shutil

import pytest
from rangeserver import RangeServer, make_idx

import gribtoarrow
from gribtoarrow import FieldReader, GribReader, _open

GEP = "gep01.t00z.pgrb2a.0p50.f003"  # GRIB2, 85 messages, no file suffix
NORWAY = "norway.grb"  # GRIB1, 510 messages, .grb suffix
ZARR_NOT_IMPLEMENTED = "Zarr support is coming"


def count(reader) -> int:
    return sum(1 for _ in reader)


@pytest.fixture()
def gep_bytes(resource):
    return (resource / GEP).read_bytes()


@pytest.fixture()
def zarr_v2(tmp_path):
    store = tmp_path / "store.zarr"
    store.mkdir()
    (store / ".zgroup").write_text('{"zarr_format": 2}')
    return store


@pytest.fixture()
def zarr_v3(tmp_path):
    store = tmp_path / "v3store"
    store.mkdir()
    (store / "zarr.json").write_text('{"zarr_format": 3, "node_type": "group"}')
    return store


@pytest.fixture()
def server(resource, gep_bytes):
    idx = make_idx(resource / GEP).encode()
    with RangeServer({"/gep.grib2": gep_bytes, "/gep.grib2.idx": idx}) as s:
        yield s


class TestAnonymousHttps:
    @pytest.mark.parametrize(
        ("url", "expected"),
        [
            (
                "gs://my-bucket/path/to/file.grib2",
                "https://storage.googleapis.com/my-bucket/path/to/file.grib2",
            ),
            (
                "s3://noaa-gfs-bdp/gfs.20240317/00/file.grib2",
                "https://noaa-gfs-bdp.s3.amazonaws.com/gfs.20240317/00/file.grib2",
            ),
            ("gs://bucket", "https://storage.googleapis.com/bucket/"),
            ("https://example.org/a.grib2", "https://example.org/a.grib2"),
            ("http://127.0.0.1:8000/a.grib2", "http://127.0.0.1:8000/a.grib2"),
        ],
    )
    def test_mapping(self, url, expected):
        assert _open._anonymous_https_url(url) == expected

    def test_gs_url_is_fetched_from_storage_endpoint(self, monkeypatch):
        calls = []
        monkeypatch.setattr(
            GribReader,
            "from_url",
            lambda url, **kw: calls.append((url, kw)) or "reader",
        )
        assert gribtoarrow.open("gs://bucket/p/f.grib2", max_workers=2) == "reader"
        assert calls == [
            ("https://storage.googleapis.com/bucket/p/f.grib2", {"max_workers": 2})
        ]

    def test_s3_url_is_fetched_from_s3_endpoint(self, monkeypatch):
        calls = []
        monkeypatch.setattr(
            GribReader, "from_url", lambda url, **kw: calls.append(url) or "reader"
        )
        gribtoarrow.open("s3://bucket/p/f.grib2")
        assert calls == ["https://bucket.s3.amazonaws.com/p/f.grib2"]


class TestFormatOverride:
    def test_invalid_format(self, resource):
        with pytest.raises(
            ValueError, match="format must be 'grib' or 'zarr', got 'netcdf'"
        ):
            gribtoarrow.open(str(resource / NORWAY), format="netcdf")

    def test_invalid_format_checked_before_source(self):
        with pytest.raises(ValueError):
            gribtoarrow.open(b"", format="GRIB")

    def test_zarr_format_forces_zarr_on_grib_file(self, resource):
        with pytest.raises(NotImplementedError, match=ZARR_NOT_IMPLEMENTED):
            gribtoarrow.open(str(resource / GEP), format="zarr")

    def test_zarr_format_forces_zarr_on_bytes(self, gep_bytes):
        with pytest.raises(NotImplementedError, match=ZARR_NOT_IMPLEMENTED):
            gribtoarrow.open(gep_bytes, format="zarr")

    def test_grib_format_forces_grib_on_unknown_name(self, tmp_path, resource):
        target = tmp_path / "data.txt"
        shutil.copy(resource / NORWAY, target)
        assert count(gribtoarrow.open(target, format="grib")) == 510

    def test_grib_format_forces_grib_on_zarr_like_url(self, monkeypatch):
        calls = []
        monkeypatch.setattr(
            GribReader, "from_url", lambda url, **kw: calls.append(url) or "reader"
        )
        assert (
            gribtoarrow.open("https://example.org/store.zarr/zarr.json", format="grib")
            == "reader"
        )
        assert calls == ["https://example.org/store.zarr/zarr.json"]

    def test_grib_format_on_url_with_kwargs(self, server):
        assert (
            count(
                gribtoarrow.open(
                    server.base + "/gep.grib2", format="grib", max_workers=2
                )
            )
            == 85
        )


class TestBytes:
    @pytest.mark.parametrize("wrap", [bytes, bytearray, memoryview])
    def test_buffer_types(self, gep_bytes, wrap):
        reader = gribtoarrow.open(wrap(gep_bytes))
        assert isinstance(reader, GribReader)
        assert count(reader) == 85

    def test_same_as_from_bytes(self, gep_bytes):
        expected = GribReader.from_bytes(gep_bytes).to_table()
        assert gribtoarrow.open(gep_bytes).to_table().equals(expected)

    def test_keyword_arguments_rejected(self, gep_bytes):
        with pytest.raises(TypeError, match="takes no keyword arguments"):
            gribtoarrow.open(gep_bytes, max_workers=2)


class TestLocalGrib:
    def test_grb_suffix(self, resource):
        reader = gribtoarrow.open(str(resource / NORWAY))
        assert isinstance(reader, GribReader)
        assert count(reader) == 510

    def test_pathlike(self, resource):
        assert count(gribtoarrow.open(resource / NORWAY)) == 510

    def test_grib_magic_without_suffix(self, tmp_path, resource):
        target = tmp_path / "data.bin"
        shutil.copy(resource / GEP, target)
        assert count(gribtoarrow.open(target)) == 85

    def test_grib_magic_detected_for_str_path(self, tmp_path, resource):
        target = tmp_path / "data.bin"
        shutil.copy(resource / GEP, target)
        assert count(gribtoarrow.open(str(target))) == 85

    def test_keyword_arguments_rejected(self, resource):
        with pytest.raises(
            TypeError,
            match="local GRIB file takes no keyword arguments, got: max_workers",
        ):
            gribtoarrow.open(resource / NORWAY, max_workers=2)

    def test_result_is_a_field_reader(self, resource):
        assert isinstance(gribtoarrow.open(resource / NORWAY), FieldReader)

    def test_where_on_result(self, resource):
        reader = gribtoarrow.open(resource / NORWAY)
        name = next(iter(GribReader(resource / NORWAY))).variable
        selected = reader.where(variable=name)
        assert 0 < count(selected) < 510


class TestZarrNotImplemented:
    def test_v2_directory_with_zgroup(self, zarr_v2):
        with pytest.raises(NotImplementedError, match=ZARR_NOT_IMPLEMENTED):
            gribtoarrow.open(zarr_v2)

    def test_v3_directory_with_zarr_json(self, zarr_v3):
        with pytest.raises(NotImplementedError, match=ZARR_NOT_IMPLEMENTED):
            gribtoarrow.open(str(zarr_v3))

    def test_zarr_name_without_metadata(self, tmp_path):
        store = tmp_path / "empty.zarr"
        store.mkdir()
        with pytest.raises(NotImplementedError, match=ZARR_NOT_IMPLEMENTED):
            gribtoarrow.open(store)

    @pytest.mark.parametrize("marker", [".zmetadata", ".zarray"])
    def test_directory_with_other_metadata_files(self, tmp_path, marker):
        store = tmp_path / "group"
        store.mkdir()
        (store / marker).write_text("{}")
        with pytest.raises(NotImplementedError):
            gribtoarrow.open(store)

    def test_zarr_url_suffix_zarr_json(self, server):
        with pytest.raises(NotImplementedError, match=ZARR_NOT_IMPLEMENTED):
            gribtoarrow.open("https://example.org/store.zarr/zarr.json")
        with pytest.raises(NotImplementedError):
            gribtoarrow.open("https://example.org/data/store/zarr.json")
        with pytest.raises(NotImplementedError):
            gribtoarrow.open("https://example.org/data/store/.zmetadata")

    def test_zarr_url_with_zarr_segment(self):
        with pytest.raises(NotImplementedError):
            gribtoarrow.open("gs://bucket/era5/full.zarr/temperature/0.0.0.0")

    def test_zarr_url_makes_no_request(self, server, monkeypatch):
        monkeypatch.setattr(
            GribReader, "from_url", lambda *a, **k: pytest.fail("no GRIB read expected")
        )
        with pytest.raises(NotImplementedError):
            gribtoarrow.open(server.base + "/store.zarr")
        assert server.requests == []


class TestLocalDetection:
    def test_plain_text_file_is_rejected_with_hint(self, tmp_path):
        target = tmp_path / "notes.txt"
        target.write_text("hello")
        with pytest.raises(ValueError, match=r"format='grib' or format='zarr'"):
            gribtoarrow.open(target)

    def test_directory_without_markers_is_rejected(self, tmp_path):
        folder = tmp_path / "plain"
        folder.mkdir()
        with pytest.raises(ValueError, match="Cannot tell the format"):
            gribtoarrow.open(str(folder))

    def test_wrong_magic_with_unknown_suffix(self, tmp_path):
        target = tmp_path / "x.dat"
        target.write_bytes(b"NOPE" * 10)
        with pytest.raises(ValueError, match="Cannot tell the format"):
            gribtoarrow.open(target)


class TestUrl:
    def test_grib_url_uses_idx_next_to_it(self, server):
        reader = gribtoarrow.open(server.base + "/gep.grib2")
        assert isinstance(reader, GribReader)
        assert count(reader) == 85
        assert "/gep.grib2.idx" in [path for path, _ in server.requests]
        assert server.ranged("/gep.grib2")  # the messages are fetched by byte range

    def test_grib_url_where_is_forwarded(self, server, resource):
        first = next(iter(GribReader(resource / GEP))).variable.upper()
        reader = gribtoarrow.open(server.base + "/gep.grib2", where={"variable": first})
        expected = count(
            GribReader(resource / GEP).where(variable=first.lower())
        )  # same messages as the index
        assert count(reader) == expected and 0 < expected < 85

    def test_grib_url_index_keyword_is_forwarded(self, server, resource):
        table = gribtoarrow.index.read_index(server.base + "/gep.grib2.idx")
        assert count(gribtoarrow.open(server.base + "/gep.grib2", index=table)) == 85
