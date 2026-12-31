"""The Parquet files of `_parquet_groups` (constant columns as one run, row groups appended with a footer of our own)
must read the same as those of pyarrow.parquet.write_table, in every reader."""
import datetime as dt
import random
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from gribtoarrow import GribReader
from gribtoarrow import _parquet_groups as groups

try:
    import duckdb
except ModuleNotFoundError:  # a development dependency
    duckdb = None

HERE = Path(__file__).resolve().parent
N = groups.CONSTANT_MIN_ROWS + 1234


def write(table, path, row_group_size=None, times=1, **kwargs):
    writer = groups.GroupWriter(path, table.schema, **kwargs)
    for _ in range(times):
        writer.write(groups.encode(table, row_group_size, **kwargs))
    writer.close()
    return pq.ParquetFile(path)


def repeat(value, kind, n=N):
    return pa.repeat(pa.scalar(value, kind), n)


def dictionary(value, n=N, kind=pa.int8()):
    return pa.DictionaryArray.from_arrays(pa.repeat(pa.scalar(1, kind), n), pa.array(["not used", value]))


CONSTANTS = {
    "int8": repeat(-3, pa.int8()),
    "int32": repeat(-(2**31), pa.int32()),
    "int64": repeat(2**62, pa.int64()),
    "uint32": repeat(2**32 - 1, pa.uint32()),
    "uint64": repeat(2**64 - 1, pa.uint64()),
    "timestamp[us]": repeat(dt.datetime(2024, 2, 29, 6), pa.timestamp("us")),
    "timestamp[ns]": pa.repeat(pa.scalar(1709186400123456789, pa.timestamp("ns")), N),
    "timestamp[us, UTC]": pa.repeat(pa.scalar(1709186400123456, pa.timestamp("us", "UTC")), N),
    "date": repeat(dt.date(2024, 2, 29), pa.date32()),
    "uint8": repeat(200, pa.uint8()),
    "int64 0": repeat(0, pa.int64()),
    "timestamp[s]": repeat(dt.datetime(1960, 2, 29, 6), pa.timestamp("s")),
    "timestamp[ms]": repeat(dt.datetime(1960, 2, 29, 6), pa.timestamp("ms")),
    "dictionary": dictionary("isobaricInhPa"),
    "dictionary not ASCII": dictionary("höhe"),
    "dictionary empty string": dictionary(""),
    "dictionary long": dictionary("x" * 300),
    "dictionary int32": dictionary("surface", kind=pa.int32()),
}
# left to pyarrow
OTHERS = {
    "null first": pa.concat_arrays([pa.nulls(1, pa.int64()), repeat(5, pa.int64(), N - 1)]),
    "null inside": pa.concat_arrays([repeat(5, pa.int64(), 100), pa.nulls(1, pa.int64()), repeat(5, pa.int64(), N - 101)]),
    "all null": pa.nulls(N, pa.int64()),
    "one other": pa.concat_arrays([repeat(5, pa.int64(), 100), pa.array([6], pa.int64()), repeat(5, pa.int64(), N - 101)]),
    "one other in a dictionary": pa.concat_arrays([dictionary("a", 100), pa.DictionaryArray.from_arrays(pa.array([0], pa.int8()), pa.array(["not used", "a"])), dictionary("a", N - 101)]),
    "string": repeat("a", pa.string()),
    "one other string": pa.concat_arrays([repeat("a", pa.string(), 100), pa.array(["b"]), repeat("a", pa.string(), N - 101)]),
    "double": repeat(-0.0, pa.float64()),
    "nan": repeat(float("nan"), pa.float64()),
    "bool": repeat(True, pa.bool_()),
}


def values_column(n=N, seed=0):
    rng = random.Random(seed)
    return pa.array([rng.choice((None, rng.random(), 1.0)) for _ in range(n)], pa.float64())


def assert_same_metadata(ours, theirs):
    a, b = ours.metadata, theirs.metadata
    assert (a.num_rows, a.num_row_groups, a.num_columns, a.created_by) == (b.num_rows, b.num_row_groups, b.num_columns, b.created_by)
    assert ours.schema.equals(theirs.schema)
    for g in range(a.num_row_groups):
        assert a.row_group(g).num_rows == b.row_group(g).num_rows
        for c in range(a.num_columns):
            x, y = a.row_group(g).column(c), b.row_group(g).column(c)
            assert (x.path_in_schema, x.num_values, x.physical_type) == (y.path_in_schema, y.num_values, y.physical_type)
            assert x.is_stats_set == y.is_stats_set
            if x.is_stats_set:
                assert x.statistics.null_count == y.statistics.null_count
                assert x.statistics.has_min_max == y.statistics.has_min_max
                # (nanoseconds would need pandas)
                if x.statistics.has_min_max and "nano" not in str(x.statistics.logical_type).lower():
                    assert repr((x.statistics.min, x.statistics.max)) == repr((y.statistics.min, y.statistics.max))


def is_run(column):
    """Whether the chunk is one written by us: a few bytes, uncompressed."""
    return column.compression == "UNCOMPRESSED" and column.total_compressed_size < 700


@pytest.mark.parametrize("name", [*CONSTANTS, *OTHERS])
@pytest.mark.parametrize("nullable", [True, False])
def test_column_kinds_against_pyarrow(tmp_path, name, nullable):
    column = {**CONSTANTS, **OTHERS}[name]
    if column.null_count and not nullable:
        pytest.skip("has nulls")
    schema = pa.schema([pa.field("c", column.type, nullable), pa.field("v", pa.float64())])
    table = pa.table([column, values_column()], schema=schema)
    ours = write(table, tmp_path / "a.parquet", compression="zstd")
    pq.write_table(table, tmp_path / "b.parquet", compression="zstd", row_group_size=N)
    theirs = pq.ParquetFile(tmp_path / "b.parquet")
    assert is_run(ours.metadata.row_group(0).column(0)) == (name in CONSTANTS)
    assert_same_metadata(ours, theirs)
    read, reference = ours.read(), theirs.read()
    read.validate(full=True)
    assert read.schema.equals(reference.schema, check_metadata=True)
    if name == "nan":
        read, reference = (t.set_column(0, "c", t["c"].combine_chunks().view(pa.int64())) for t in (read, reference))
    if pa.types.is_dictionary(column.type):  # pyarrow keeps the unused entries of the dictionary
        read, reference = (t.set_column(0, "c", t["c"].cast(pa.string())) for t in (read, reference))
    assert read.equals(reference)
    a, b = (pl.read_parquet(tmp_path / f, use_pyarrow=False) for f in ("a.parquet", "b.parquet"))
    assert a.equals(b)
    if duckdb is None:
        return
    query = "SELECT count(*), count(c), min(c)::VARCHAR, max(c)::VARCHAR, sum(hash(c)), sum(hash(v)) FROM '{}'"
    assert duckdb.sql(query.format((tmp_path / "a.parquet").as_posix())).fetchall() == duckdb.sql(
        query.format((tmp_path / "b.parquet").as_posix())).fetchall()


def test_chunked_constants(tmp_path):
    half = N // 2 + 1
    same = pa.chunked_array([dictionary("a", half), pa.DictionaryArray.from_arrays(repeat(0, pa.int8(), half), pa.array(["a"]))])
    differ = pa.chunked_array([dictionary("a", half), dictionary("b", half)])
    table = pa.table({"same": same, "differ": differ, "v": values_column(2 * half)})
    file = write(table, tmp_path / "a.parquet")
    row_group = file.metadata.row_group(0)
    assert is_run(row_group.column(0)) and row_group.column(1).compression == "SNAPPY"
    read = file.read()
    for name in ("same", "differ"):
        assert read[name].cast(pa.string()).equals(table[name].cast(pa.string()))


@pytest.mark.parametrize("n", [0, 1, 10, groups.CONSTANT_MIN_ROWS - 1, groups.CONSTANT_MIN_ROWS])
def test_sizes(tmp_path, n):
    table = pa.table({"c": repeat(1, pa.int64(), n), "v": values_column(n)})
    file = write(table, tmp_path / "a.parquet", times=3)
    assert file.read().equals(pa.concat_tables([table] * 3))
    assert pl.read_parquet(tmp_path / "a.parquet").height == 3 * n


def test_sliced_columns(tmp_path):
    column = pa.concat_arrays([pa.array([1, 2], pa.int64()), repeat(5, pa.int64()), pa.array([3], pa.int64())])
    table = pa.table({"c": column.slice(2, N), "d": column.slice(1, N), "v": values_column()})
    file = write(table, tmp_path / "a.parquet")
    row_group = file.metadata.row_group(0)
    assert is_run(row_group.column(0)) and not is_run(row_group.column(1))
    assert file.read().equals(table)


def test_row_group_size_and_many_groups(tmp_path):
    n = 3 * N + 7
    table = pa.table({"c": repeat(9, pa.int32(), n), "v": values_column(n)})
    file = write(table, tmp_path / "a.parquet", row_group_size=N, times=2)
    assert [file.metadata.row_group(i).num_rows for i in range(8)] == [N, N, N, 7] * 2
    assert file.read().equals(pa.concat_tables([table] * 2))
    small = pa.table({"v": [1.5]})
    many = write(small, tmp_path / "b.parquet", times=300)  # the footer lists get a long size
    assert many.metadata.num_row_groups == 300 and many.read()["v"].to_pylist() == [1.5] * 300


def test_only_constant_columns(tmp_path):
    table = pa.table({"a": repeat(1, pa.int64()), "b": repeat(2, pa.int32())})
    assert write(table, tmp_path / "a.parquet").read().equals(table)


def test_nested_columns_keep_their_place(tmp_path):
    v = pa.array([float(i) for i in range(N)])
    point = pa.StructArray.from_arrays([v, v], ["x", "y"])
    lists = pa.array([[i, i + 1] for i in range(N)])
    table = pa.table({"p": point, "c": repeat(7, pa.int64()), "l": lists, "d": repeat(8, pa.int32())})
    file = write(table, tmp_path / "a.parquet")
    assert [file.metadata.row_group(0).column(i).path_in_schema.split(".")[0] for i in range(5)] == ["p", "p", "c", "l", "d"]
    assert file.read().equals(table)


@pytest.mark.parametrize("compression", ["zstd", "snappy", "lz4", "gzip", "brotli", "none"])
def test_codecs(tmp_path, compression):
    table = pa.table({"c": repeat(7, pa.int64()), "v": values_column()})
    assert write(table, tmp_path / "a.parquet", compression=compression).read().equals(table)
    assert pl.read_parquet(tmp_path / "a.parquet")["c"].sum() == 7 * N


def test_metadata_and_another_schema(tmp_path):
    table = pa.table({"c": repeat(7, pa.int64()), "v": values_column()}).replace_schema_metadata({b"a": b"1"})
    writer = groups.GroupWriter(tmp_path / "a.parquet", table.schema)
    writer.write(groups.encode(table))
    with pytest.raises(ValueError, match="schema"):
        writer.write(groups.encode(table.rename_columns(["c", "w"])))
    writer.add_key_value_metadata({b"added": "é".encode()})
    writer.close()
    writer.close()
    metadata = pq.read_metadata(tmp_path / "a.parquet").metadata
    assert metadata[b"a"] == b"1" and metadata[b"added"] == "é".encode()
    assert pq.read_table(tmp_path / "a.parquet").schema.metadata[b"a"] == b"1"


def test_filters_on_constant_columns(tmp_path):
    writer = None
    for i in range(4):
        table = pa.table({"id": repeat(i, pa.int64()), "name": dictionary(f"n{i}"), "v": values_column(seed=i)})
        writer = writer or groups.GroupWriter(tmp_path / "a.parquet", table.schema)
        writer.write(groups.encode(table))
    writer.close()
    path = (tmp_path / "a.parquet").as_posix()
    assert pq.read_table(path, filters=[("id", "==", 2)]).num_rows == N
    assert pq.read_table(path, filters=[("name", "==", "n3")]).num_rows == N
    assert pl.scan_parquet(path).filter(pl.col("id") >= 2).collect().height == 2 * N
    if duckdb is None:
        return
    assert duckdb.sql(f"SELECT name, count(*) FROM '{path}' WHERE id IN (1, 3) GROUP BY name ORDER BY name").fetchall() == [("n1", N), ("n3", N)]


@pytest.mark.parametrize("name", ["gep01.t00z.pgrb2a.0p50.f003", "norway.grb", "multi_version_multi_grids.grib"])
@pytest.mark.parametrize("workers", [1, 4])
def test_single_file_is_that_of_one_pyarrow_writer(tmp_path, name, workers):
    path = str(HERE / name)
    out = str(tmp_path / "a.parquet")
    result = GribReader(path).to_parquet(out, single_file=True, max_workers=workers)
    expected = [GribReader(path).to_table(max_workers=1)]
    read = pq.read_table(out)
    assert result.rows == read.num_rows
    assert read.replace_schema_metadata(None).cast(expected[0].schema.remove_metadata()).equals(expected[0].replace_schema_metadata(None))
    assert pq.ParquetFile(out).metadata.num_row_groups == result.messages
