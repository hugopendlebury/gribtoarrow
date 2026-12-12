"""GribReader.to_parquet: the datasets read back to the same rows as to_table."""
import os

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from arrow_versions import read_types

from gribtoarrow import GribReader, ParquetResult

LOCATIONS = pl.DataFrame({
    "lat": [39.0, 51.5, 59.91, 60.39, 35.7, -33.9],
    "lon": [-98.0, -0.1, 10.75, 5.32, 139.7, 151.2],
}).to_arrow()

FILES = ["multi_version_multi_grids.grib", "lambert_small.grib2"]


def _sorted(table, keys=("message_id",)):
    return table.sort_by([(k, "ascending") for k in keys])


def _plain(column):
    # dictionaries are compared by value: their order depends on which message was written first
    column = column.combine_chunks()
    return column.dictionary_decode() if pa.types.is_dictionary(column.type) else column


def _same(actual, expected):
    """Same columns, types and values (the schema metadata may differ)."""
    assert actual.schema.names == expected.schema.names
    assert read_types(actual.schema) == read_types(expected.schema)  # see tests/arrow_versions.py
    assert actual.num_rows == expected.num_rows
    for name in expected.column_names:
        assert _plain(actual[name]).equals(_plain(expected[name])), name


def _read(path, **kwargs):
    # partitioning=None: the files hold every column, the directory names are not needed
    return pq.read_table(path, partitioning=None, **kwargs)


def _read_hive(path, like):
    """A partitioned directory with its key columns (read from the directory names) in the types and order of ``like``."""
    table = pq.read_table(path)
    columns = {}
    for field in like.schema:
        column = table[field.name].combine_chunks()
        if pa.types.is_dictionary(column.type) and not pa.types.is_dictionary(field.type):
            column = column.dictionary_decode()
        columns[field.name] = column.cast(field.type)
    return pa.table(columns)


def _leftovers(directory):
    return [name for name in os.listdir(directory) if ".tmp-" in name]


@pytest.fixture()
def out(tmp_path):
    return tmp_path / "dataset"


class TestLong:
    @pytest.mark.parametrize("name", FILES)
    @pytest.mark.parametrize("workers", [1, 4])
    def test_round_trip(self, resource, out, name, workers):
        path = str(resource / name)
        expected = GribReader(path).to_table(1)
        result = GribReader(path).to_parquet(out, max_workers=workers)
        assert isinstance(result, ParquetResult)
        assert result.rows == expected.num_rows
        assert result.messages == len(set(expected["message_id"].to_pylist()))
        assert result.path == str(out)
        assert result.files == sorted(result.files) and all(f.endswith(".parquet") for f in result.files)
        _same(_sorted(_read(out)), expected)

    def test_polars_reads_the_dataset(self, resource, out):
        path = str(resource / "multi_version_multi_grids.grib")
        expected = pl.from_arrow(GribReader(path).to_table(1))
        GribReader(path).to_parquet(out, max_workers=3)
        actual = pl.scan_parquet(str(out) + "/**/*.parquet", hive_partitioning=False).collect()
        assert actual.sort("message_id").equals(expected)

    def test_single_file(self, resource, out):
        path = str(resource / "multi_version_multi_grids.grib")
        expected = GribReader(path).to_table(1)
        result = GribReader(path).to_parquet(out, max_workers=4, single_file=True)
        assert result.files == [str(out)]
        assert out.is_file()
        _same(pq.read_table(out), expected)  # in file order, no sorting needed

    def test_workers_give_the_same_data(self, resource, tmp_path):
        path = str(resource / "multi_version_multi_grids.grib")
        GribReader(path).to_parquet(tmp_path / "w1", max_workers=1)
        GribReader(path).to_parquet(tmp_path / "w8", max_workers=8)
        _same(_sorted(_read(tmp_path / "w1")), _sorted(_read(tmp_path / "w8")))

    def test_from_bytes(self, resource, out):
        path = resource / "lambert_small.grib2"
        expected = GribReader(str(path)).to_table(1)
        GribReader.from_bytes(path.read_bytes()).to_parquet(out, max_workers=2)
        _same(_sorted(_read(out)), expected)

    def test_with_locations_and_conversions(self, resource, out):
        path = str(resource / "gep01.t00z.pgrb2a.0p50.f003")
        conversions = pl.DataFrame({
            "parameterId": [167],
            "addition_value": [-273.15],
            "subtraction_value": [None],
            "multiplication_value": [None],
            "division_value": [None],
            "ceiling_value": [None],
        }).cast({c: pl.Float64 for c in ["addition_value", "subtraction_value", "multiplication_value",
                                          "division_value", "ceiling_value"]}).to_arrow()

        def reader():
            return GribReader(path).with_locations(LOCATIONS).with_conversions(conversions)

        expected = reader().to_table(1)
        assert expected.num_rows > 0
        reader().to_parquet(out, max_workers=4)  # locations are used by default, like to_table
        _same(_sorted(_read(out), ("message_id", "lat", "lon")), _sorted(expected, ("message_id", "lat", "lon")))

    def test_locations_can_be_ignored(self, resource, out):
        path = str(resource / "lambert_small.grib2")
        expected = GribReader(path).to_table(1)
        GribReader(path).with_locations(LOCATIONS).to_parquet(out, with_locations=False)
        _same(_sorted(_read(out)), expected)

    def test_max_rows_per_file_and_row_groups(self, resource, out):
        path = str(resource / "multi_version_multi_grids.grib")
        expected = GribReader(path).to_table(1)
        result = GribReader(path).to_parquet(out, max_workers=1, max_rows_per_file=60000, row_group_size=20000)
        assert len(result.files) > 1
        assert all(pq.ParquetFile(f).metadata.num_row_groups >= 1 for f in result.files)
        assert max(pq.ParquetFile(f).metadata.row_group(0).num_rows for f in result.files) <= 20000
        _same(_sorted(_read(out)), expected)

    @pytest.mark.parametrize("compression", ["zstd", "snappy", "lz4", "none"])
    def test_codecs(self, resource, out, compression):
        path = str(resource / "lambert_small.grib2")
        GribReader(path).to_parquet(out, compression=compression, byte_stream_split=compression in ("zstd", "lz4"))
        _same(_sorted(_read(out)), GribReader(path).to_table(1))

    def test_float32_is_opt_in_and_lossy(self, resource, out):
        path = str(resource / "lambert_small.grib2")
        GribReader(path).to_parquet(out, float32=True)
        table = _sorted(_read(out))
        expected = GribReader(path).to_table(1)
        assert table.schema.field("Values").type == pa.float32()
        assert table.schema.field("Latitudes").type == pa.float64()
        assert table["Values"].cast(pa.float64()).equals(expected["Values"].cast(pa.float32()).cast(pa.float64()))


class TestPartitioned:
    def test_hive_partitions(self, resource, out):
        path = str(resource / "multi_version_multi_grids.grib")
        expected = GribReader(path).to_table(1)
        result = GribReader(path).to_parquet(out, max_workers=4, partition_by=["shortName", "typeOfLevel"])
        names = {name for name in os.listdir(out)}
        assert names == {f"shortName={s}" for s in set(expected["shortName"].to_pylist())}
        assert all("typeOfLevel=" in f for f in result.files)
        _same(_sorted(_read_hive(out, expected)), expected)

    def test_hive_reading_gives_the_partition_columns_too(self, resource, out):
        path = str(resource / "multi_version_multi_grids.grib")
        GribReader(path).to_parquet(out, partition_by=["shortName"])
        table = pl.scan_parquet(str(out) + "/**/*.parquet", hive_partitioning=True).collect()
        assert table.height == GribReader(path).to_table(1).num_rows
        assert table.columns.count("shortName") == 1

    def test_partitioned_equals_single_file(self, resource, tmp_path):
        path = str(resource / "multi_version_multi_grids.grib")
        GribReader(path).to_parquet(tmp_path / "a", partition_by=["shortName", "step"], max_workers=4)
        GribReader(path).to_parquet(tmp_path / "b", single_file=True, max_workers=4)
        single = pq.read_table(tmp_path / "b")
        _same(_sorted(_read_hive(tmp_path / "a", single)), single)

    def test_bad_key(self, resource, out):
        path = str(resource / "lambert_small.grib2")
        with pytest.raises(ValueError, match="notAKey"):
            GribReader(path).to_parquet(out, partition_by=["notAKey"])
        assert not out.exists()
        assert _leftovers(out.parent) == []

    def test_invalid_arguments(self, resource, out):
        path = str(resource / "lambert_small.grib2")
        with pytest.raises(TypeError):
            GribReader(path).to_parquet(out, partition_by="shortName")  # ty: ignore[invalid-argument-type]
        with pytest.raises(ValueError):
            GribReader(path).to_parquet(out, partition_by=[""])
        with pytest.raises(ValueError):
            GribReader(path).to_parquet(out, single_file=True, partition_by=["shortName"])
        with pytest.raises(ValueError):
            GribReader(path).to_parquet(out, layout="wide")  # ty: ignore[invalid-argument-type]
        with pytest.raises(ValueError):
            GribReader(path).to_parquet(out, existing="merge")  # ty: ignore[invalid-argument-type]
        with pytest.raises(ValueError):
            GribReader(path).to_parquet(out, max_rows_per_file=0)
        with pytest.raises(ValueError):
            GribReader(path).with_locations(LOCATIONS).to_parquet(out, layout="normalized")
        assert not out.exists() and _leftovers(out.parent) == []


class TestNormalized:
    @pytest.mark.parametrize("name", FILES)
    @pytest.mark.parametrize("partition_by", [None, ["shortName"]])
    def test_join_gives_the_long_table(self, resource, out, name, partition_by):
        path = str(resource / name)
        expected = GribReader(path).to_table(1)
        result = GribReader(path).to_parquet(out, max_workers=4, layout="normalized", partition_by=partition_by)
        assert result.rows == expected.num_rows
        values = pl.from_arrow(pq.read_table(out / "values"))  # the partition key comes from the directory names
        grid = pl.from_arrow(_read(out / "grid"))
        assert values.schema["point"] == pl.UInt32 and grid.schema["point"] == pl.UInt32
        assert "Latitudes" not in values.columns
        joined = values.join(grid, on=["grid_id", "point"], how="left").sort("message_id", "point")
        long = pl.from_arrow(expected)
        assert joined.drop("grid_id", "point").select(long.columns).equals(long)

    def test_grids_are_written_once(self, resource, out):
        path = str(resource / "multi_version_multi_grids.grib")
        GribReader(path).to_parquet(out, max_workers=4, layout="normalized")
        grid = pl.from_arrow(_read(out / "grid"))
        # 12 messages on 2 grid sizes, each size with at most two coordinate arrays (scanning order)
        assert grid.n_unique("grid_id") <= 4
        assert grid.n_unique(["grid_id", "point"]) == grid.height

    def test_workers_give_the_same_data(self, resource, tmp_path):
        path = str(resource / "multi_version_multi_grids.grib")
        for workers in (1, 8):
            GribReader(path).to_parquet(tmp_path / str(workers), layout="normalized", max_workers=workers)
        for part in ("values", "grid"):
            a, b = (_sorted(_read(tmp_path / w / part), ("grid_id", "point") if part == "grid" else ("message_id", "point"))
                    for w in ("1", "8"))
            _same(a, b)


class TestExistingAndAtomicity:
    def test_existing_target_raises(self, resource, out):
        path = str(resource / "lambert_small.grib2")
        out.mkdir()
        (out / "keep.txt").write_text("keep")
        with pytest.raises(FileExistsError):
            GribReader(path).to_parquet(out)
        assert [p.name for p in out.iterdir()] == ["keep.txt"]
        assert _leftovers(out.parent) == []

    def test_existing_file_raises_for_single_file(self, resource, out):
        out.write_text("x")
        with pytest.raises(FileExistsError):
            GribReader(str(resource / "lambert_small.grib2")).to_parquet(out, single_file=True)
        assert out.read_text() == "x"

    def test_overwrite_replaces(self, resource, out):
        path = str(resource / "lambert_small.grib2")
        out.mkdir()
        (out / "old.txt").write_text("old")
        GribReader(path).to_parquet(out, existing="overwrite")
        assert not (out / "old.txt").exists()
        _same(_sorted(_read(out)), GribReader(path).to_table(1))
        assert _leftovers(out.parent) == []

    def test_overwrite_a_file_with_single_file(self, resource, out):
        path = str(resource / "lambert_small.grib2")
        out.write_text("old")
        GribReader(path).to_parquet(out, single_file=True, existing="overwrite")
        _same(pq.read_table(out), GribReader(path).to_table(1))

    @pytest.mark.parametrize("kwargs", [{}, {"single_file": True}, {"partition_by": ["shortName"]},
                                        {"layout": "normalized"}])
    def test_failure_leaves_nothing_behind(self, resource, out, monkeypatch, kwargs):
        import gribtoarrow._reader as reader_module

        real = reader_module._message_table
        calls = []

        def failing(message, with_locations, *rest):
            calls.append(1)
            if len(calls) == 6:
                raise RuntimeError("injected failure")
            return real(message, with_locations, *rest)

        monkeypatch.setattr(reader_module, "_message_table", failing)
        path = str(resource / "multi_version_multi_grids.grib")
        with pytest.raises(RuntimeError, match="injected"):
            GribReader(path).to_parquet(out, max_workers=3, **kwargs)
        assert os.listdir(out.parent) == []

    def test_failed_overwrite_keeps_the_old_data(self, resource, out, monkeypatch):
        import gribtoarrow._reader as reader_module

        path = str(resource / "multi_version_multi_grids.grib")
        out.mkdir()
        (out / "old.txt").write_text("old")
        real = reader_module._message_table

        def failing(message, with_locations, *rest):
            if message.get_grib_message_id() == 5:
                raise RuntimeError("injected failure")
            return real(message, with_locations, *rest)

        monkeypatch.setattr(reader_module, "_message_table", failing)
        with pytest.raises(RuntimeError):
            GribReader(path).to_parquet(out, existing="overwrite")
        assert [p.name for p in out.iterdir()] == ["old.txt"]
        assert _leftovers(out.parent) == []

    def test_str_and_pathlike_paths(self, resource, out):
        path = str(resource / "lambert_small.grib2")
        result = GribReader(path).to_parquet(str(out))
        assert result.path == str(out)
