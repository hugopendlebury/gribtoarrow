"""to_parquet(partition_by=...) writes a directory that hive discovery reads back (issue #75)."""
import glob
import json
import os
import shutil

import polars as pl
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest
from arrow_versions import as_read

from gribtoarrow import GribReader, TableReader, _parquet

GRIB = os.path.join(os.path.dirname(__file__), "gep01.t00z.pgrb2a.0p50.f003")
KEYS = [["shortName"], ["level"], ["step"], ["shortName", "level"]]
IDS = ["shortName", "level", "step", "shortName+level"]


def _reader():
    return GribReader(GRIB).where(variable=["t", "u"], level=[500.0, 850.0], level_type="isobaricInhPa")


def _normal(table):
    """Values only (dictionaries decoded, partition columns cast to the to_table types), rows sorted."""
    columns = {}
    for name in table.column_names:
        column = table[name].combine_chunks()
        if pa.types.is_dictionary(column.type):
            column = column.dictionary_decode()
        if pa.types.is_large_string(column.type):
            column = column.cast(pa.string())
        if name in ("level", "step"):
            column = column.cast(pa.int64())
        columns[name] = column
    table = pa.table(columns)
    return table.sort_by([("message_id", "ascending"), ("Latitudes", "ascending"), ("Longitudes", "ascending")])


@pytest.fixture(scope="module")
def expected():
    return _normal(_reader().to_table())


@pytest.fixture(scope="module", params=KEYS, ids=IDS)
def export(request, tmp_path_factory):
    out = str(tmp_path_factory.mktemp("parts") / "out")
    _reader().to_parquet(out, partition_by=request.param)
    return out, request.param


def _same(actual, expected):
    actual = _normal(actual.select(expected.column_names))
    assert actual.num_rows == expected.num_rows
    for name in expected.column_names:
        assert actual[name].equals(expected[name]), name


def test_pq_read_table_reads_the_directory(export, expected):
    out, _ = export
    _same(pq.read_table(out), expected)


def test_pyarrow_dataset_with_hive_reads_the_directory(export, expected):
    out, keys = export
    dataset = ds.dataset(out, partitioning="hive")
    for key in keys:
        assert key in dataset.schema.names
    _same(dataset.to_table(), expected)


def test_polars_hive_scan_reads_the_directory(export, expected):
    out, _ = export
    frame = pl.scan_parquet(out + "/**/*.parquet", hive_partitioning=True).collect()
    _same(frame.to_arrow(), expected)


def test_every_file_has_the_same_schema_without_the_keys(export):
    out, keys = export
    files = glob.glob(out + "/**/*.parquet", recursive=True)
    assert len(files) > 1
    schemas = {pq.read_schema(f).remove_metadata() for f in files}
    assert len(schemas) == 1
    assert not set(keys) & set(schemas.pop().names)  # the keys are in the directory names only


def test_partition_key_types_are_what_hive_infers(export):
    out, keys = export
    inferred = ds.dataset(out, partitioning="hive").partitioning.schema
    expected = {"shortName": pa.string(), "level": pa.int32(), "step": pa.int32()}
    for key in keys:
        assert inferred.field(key).type == expected[key]


def test_other_dictionary_columns_keep_the_declared_index_width(export):
    out, keys = export
    for f in glob.glob(out + "/**/*.parquet", recursive=True):
        schema = pq.read_schema(f)
        for name in ("shortName", "typeOfLevel"):
            if name not in keys:
                assert schema.field(name).type == as_read(pa.dictionary(pa.int8(), pa.string()))


def test_a_non_partitioned_export_keeps_the_dictionaries(tmp_path):
    _reader().to_parquet(tmp_path / "plain")
    for f in glob.glob(str(tmp_path / "plain" / "*.parquet")):
        assert pq.read_schema(f).field("shortName").type == as_read(pa.dictionary(pa.int8(), pa.string()))


def test_normalized_layout_partitions_read_back(tmp_path):
    out = str(tmp_path / "norm")
    _reader().to_parquet(out, layout="normalized", partition_by=["shortName"])
    values = ds.dataset(out + "/values", partitioning="hive").to_table()
    assert values.num_rows == _reader().to_table().num_rows
    assert pq.read_table(out + "/values").num_rows == values.num_rows


def test_to_table_schema_is_unchanged():
    schema = _reader().to_table().schema
    assert schema.field("shortName").type == pa.dictionary(pa.int8(), pa.string())
    assert schema.field("level").type == pa.int64()


def test_table_reader_reads_a_partitioned_export(tmp_path):
    from gribtoarrow import TableReader

    out = str(tmp_path / "out")
    _reader().to_parquet(out, partition_by=["shortName", "level"])
    table = TableReader(out).to_table()
    assert table.num_rows == _reader().to_table().num_rows
    assert table.schema.field("level").type == pa.int64()  # TableReader gives the to_table types
    assert table.schema.field("shortName").type == pa.dictionary(pa.int8(), pa.string())
    assert set(table["level"].to_pylist()) == {500, 850}


def test_every_file_keeps_its_keys_in_its_metadata(export):
    out, keys = export
    for path in glob.glob(os.path.join(out, "**", "*.parquet"), recursive=True):
        metadata = pq.read_schema(path).metadata
        readable = json.loads(metadata[_parquet.PARTITION_KEYS])
        stored = _parquet.partition_keys(metadata)
        assert list(readable) == list(keys) == stored.column_names
        # the directory names say the same
        names = dict(part.split("=", 1) for part in os.path.relpath(os.path.dirname(path), out).split(os.sep))
        assert {k: str(v) for k, v in readable.items()} == names
        assert stored.to_pylist()[0] == readable


def test_a_file_moved_out_of_its_directory_keeps_its_keys(export, tmp_path):
    out, keys = export
    path = sorted(glob.glob(os.path.join(out, "**", "*.parquet"), recursive=True))[0]
    lone = tmp_path / "lone.parquet"
    shutil.copy(path, lone)
    assert not set(keys) & set(pq.read_schema(lone).names)
    table = TableReader(str(lone)).to_table()
    stored = _parquet.partition_keys(pq.read_schema(lone).metadata).to_pylist()[0]
    types = _reader().to_table().schema  # the keys come back with the types of to_table()
    for key in keys:
        assert table.schema.field(key).type == types.field(key).type
        column = table[key].combine_chunks()
        if pa.types.is_dictionary(column.type):
            column = column.dictionary_decode()
        assert set(column.to_pylist()) == {stored[key]}


def test_polars_needs_hive_partitioning_for_a_glob(export):
    out, keys = export
    assert not set(keys) & set(pl.scan_parquet(os.path.join(out, "**", "*.parquet")).collect_schema().names())
    assert set(keys) <= set(pl.scan_parquet(os.path.join(out, "**", "*.parquet"), hive_partitioning=True).collect_schema().names())

