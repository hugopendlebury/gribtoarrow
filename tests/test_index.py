import pyarrow as pa
import pytest

from gribtoarrow import index
from gribtoarrow.index import filter_index, read_index

GFS = "gfs.t00z.pgrb2.0p25.f000.idx"
HRRR = "hrrr.t00z.wrfsfcf00.grib2.idx"
ECMWF = "ecmwf_oper_fc.index"


@pytest.fixture()
def data(resource):
    return resource / "data"


class TestWgrib2:
    def test_gfs_columns_and_types(self, data):
        table = read_index(data / GFS)
        assert table.column_names == [
            "message", "offset", "length", "date", "variable", "level", "forecast", "extra", "line",
        ]  # fmt: skip
        assert table.schema.field("offset").type == pa.int64()
        assert table.schema.field("length").type == pa.int64()
        assert table.num_rows == 30 + 5 + 2
        row = table.slice(0, 1).to_pylist()[0]
        assert row["message"] == 1
        assert row["offset"] == 0
        assert row["length"] == 863038
        assert row["date"] == "2026120100"
        assert row["variable"] == "PRMSL"
        assert row["level"] == "mean sea level"
        assert row["line"].startswith("1:0:d=2026120100:")

    def test_lengths_are_distance_to_next_offset(self, data):
        table = read_index(data / GFS)
        offsets = table.column("offset").to_pylist()
        lengths = table.column("length").to_pylist()
        for i in range(table.num_rows - 1):
            assert lengths[i] == offsets[i + 1] - offsets[i]
        assert lengths[-1] is None

    def test_total_size_gives_last_length(self, data):
        table = read_index(data / GFS, total_size=498_226_930 + 1000)
        assert table.column("length").to_pylist()[-1] == 1000

    def test_values(self, data):
        table = read_index(data / GFS)
        tmp = filter_index(table, {"variable": "TMP", "level": "2 m above ground"})
        assert tmp.num_rows == 1
        row = tmp.to_pylist()[0]
        assert row["message"] == 580
        assert row["offset"] == 407157286
        assert row["length"] == 408024870 - 407157286
        assert row["forecast"] == "anl"
        assert row["level"] == "2 m above ground"

    def test_accumulation_forecast_field(self):
        content = "1:0:d=2026120100:APCP:surface:6-12 hour acc fcst:\n2:100:d=2026120100:TMP:2 m above ground:anl:\n"
        table = read_index(content)
        assert table.column("forecast").to_pylist() == ["6-12 hour acc fcst", "anl"]
        assert table.column("length").to_pylist() == [100, None]

    def test_extra_fields_and_ensemble(self):
        table = read_index("1:0:d=2026120100:TMP:2 m above ground:anl:ENS=low-res ctl:\n")
        assert table.to_pylist()[0]["extra"] == "ENS=low-res ctl"

    def test_hrrr(self, data):
        table = read_index(data / HRRR)
        assert table.num_rows == 40
        assert table.column("variable")[0].as_py() == "REFC"
        assert table.column("offset").to_pylist()[:3] == [0, 359995, 513196]
        assert table.column("length").to_pylist()[:2] == [359995, 153201]
        # unnamed parameters keep wgrib2's description as the variable
        assert table.column("variable")[2].as_py().startswith("var discipline=0")

    def test_sources(self, data):
        path = data / GFS
        expected = read_index(path)
        assert read_index(str(path)).equals(expected)
        assert read_index(path.read_bytes()).equals(expected)
        assert read_index(path.read_text()).equals(expected)
        assert read_index(path, format="wgrib2").equals(expected)

    def test_bad_lines(self):
        with pytest.raises(ValueError):
            read_index("1:0:d=2026:TMP\n", format="wgrib2")


class TestEcmwf:
    def test_columns(self, data):
        table = read_index(data / ECMWF)
        assert table.num_rows == 40
        names = table.column_names
        assert names[:2] == ["offset", "length"]
        for key in ("param", "levtype", "levelist", "step", "date", "time", "stream", "line"):
            assert key in names
        assert "_offset" not in names and "_length" not in names
        assert table.schema.field("offset").type == pa.int64()
        assert table.schema.field("length").type == pa.int64()
        assert table.schema.field("param").type == pa.string()

    def test_values_and_nulls(self, data):
        table = read_index(data / ECMWF)
        first = table.to_pylist()[0]
        assert first["offset"] == 0
        assert first["length"] == 896851
        assert first["param"] == "z"
        assert first["levtype"] == "sfc"
        assert first["levelist"] is None  # surface fields have no level
        assert first["step"] == "0"
        pressure = filter_index(table, {"levtype": "pl", "param": ["z", "gh"]})
        assert pressure.num_rows >= 2
        assert set(pressure.column("levelist").to_pylist()) <= {str(x) for x in range(0, 1001)}

    def test_offsets_are_contiguous(self, data):
        table = read_index(data / ECMWF)
        offsets, lengths = table.column("offset").to_pylist(), table.column("length").to_pylist()
        assert all(offsets[i] + lengths[i] == offsets[i + 1] for i in range(len(offsets) - 1))

    def test_explicit_format(self, data):
        assert read_index(data / ECMWF, format="ecmwf").equals(read_index(data / ECMWF))


class TestAutoAndErrors:
    def test_detects_formats(self, data):
        assert "variable" in read_index(data / HRRR).column_names
        assert "param" in read_index(data / ECMWF).column_names

    def test_unknown_format(self, data):
        with pytest.raises(ValueError, match="Unknown index format"):
            read_index(data / GFS, format="nope")

    def test_unrecognised_content(self):
        with pytest.raises(ValueError, match="Unrecognised"):
            read_index("hello\nworld\n")

    def test_empty(self):
        with pytest.raises(ValueError, match="empty"):
            read_index(b"\n\n")


class TestFilter:
    def test_dict_lists_and_columns(self, data):
        table = read_index(data / GFS)
        got = filter_index(table, {"variable": ["TMP", "RH"], "level": "2 m above ground"})
        assert got.column("variable").to_pylist() == ["TMP", "RH"]

    def test_dict_matches_numbers_as_text(self, data):
        table = read_index(data / ECMWF)
        assert filter_index(table, {"step": 0}).num_rows == 40
        assert filter_index(table, {"offset": 0}).num_rows == 1

    def test_callable(self, data):
        table = read_index(data / GFS)
        got = filter_index(table, lambda row: row["variable"] == "UGRD" and row["offset"] > 0)
        assert got.num_rows == 2

    def test_regex_on_line(self, data):
        table = read_index(data / GFS)
        got = filter_index(table, r":(TMP|DPT):2 m above ground:")
        assert got.column("variable").to_pylist() == ["TMP", "DPT"]

    def test_none_is_everything(self, data):
        table = read_index(data / GFS)
        assert filter_index(table, None).equals(table)

    def test_unknown_column(self, data):
        with pytest.raises(ValueError, match="Unknown index column"):
            filter_index(read_index(data / GFS), {"nope": 1})

    def test_module_exports(self):
        import gribtoarrow

        assert gribtoarrow.index is index
        assert gribtoarrow.read_index is read_index
