"""`gribtoarrow.open` on Zarr stores: the same table, selection and Parquet output as the `ZarrReader` they return."""

import datetime
import shutil
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from rangeserver import RangeServer

import gribtoarrow
from gribtoarrow import ZarrField, ZarrReader

STORES = Path(__file__).parent / "data" / "zarr" / "stores"
D = datetime.datetime


def served(stem: str, prefix: str = "/z") -> dict[str, bytes]:
    root = STORES / f"{stem}.zarr"
    return {
        f"{prefix}/{p.relative_to(root).as_posix()}": p.read_bytes()
        for p in root.rglob("*")
        if p.is_file()
    }


@pytest.mark.parametrize(
    "stem", ["era5_like_v2", "pm180_v3", "sharded_v3", "packed_int16_v2"]
)
def test_open_to_table_equals_zarr_reader(stem):
    store = STORES / f"{stem}.zarr"
    table = gribtoarrow.open(store).to_table()
    assert table.equals(ZarrReader(store).to_table())


def test_rows_are_fields_times_grid_points():
    store = STORES / "era5_like_v2.zarr"
    fields = list(gribtoarrow.open(store))
    grid = fields[0].get_data().num_rows
    assert grid == 37 * 72
    table = gribtoarrow.open(store).to_table()
    assert table.num_rows == len(fields) * grid == 8 * 2664


def test_each_field_is_its_own_block_of_rows():
    store = STORES / "pm180_v3.zarr"
    fields = list(gribtoarrow.open(store))
    table = gribtoarrow.open(store).to_table()
    grid = fields[0].get_data().num_rows
    for index, field in enumerate(fields):
        block = table.slice(index * grid, grid)
        assert block.column("Values").equals(field.get_data().column("Values"))
        assert set(block.column("shortName").to_pylist()) == {field.variable}


def test_open_returns_a_zarr_reader():
    reader = gribtoarrow.open(STORES / "era5_like_v2.zarr")
    assert isinstance(reader, ZarrReader)
    assert all(isinstance(field, ZarrField) for field in reader)


def test_where_variable_and_valid_time_slice():
    store = STORES / "era5_like_v2.zarr"
    reader = gribtoarrow.open(store).where(
        variable="temperature", valid_time=slice(D(2020, 6, 1, 3), D(2020, 6, 1, 12))
    )
    fields = list(reader)
    assert len(fields) == 3
    assert {field.variable for field in fields} == {"temperature"}
    assert {field.valid_time for field in fields} == {D(2020, 6, 1, 6)}


def test_where_single_variable_selects_all_its_fields():
    reader = gribtoarrow.open(STORES / "era5_like_v2.zarr").where(
        variable="2m_temperature"
    )
    table = reader.to_table()
    assert table.num_rows == 2 * 2664
    assert set(table.column("shortName").to_pylist()) == {"2m_temperature"}


def test_to_parquet_round_trip(tmp_path):
    store = STORES / "era5_like_v2.zarr"
    expected = gribtoarrow.open(store).to_table()
    result = gribtoarrow.open(store).to_parquet(tmp_path / "out")
    assert result.rows == expected.num_rows
    assert result.messages == 8
    # the files are written in parallel: compare by message, not by file order
    back = pq.read_table(tmp_path / "out", partitioning=None).sort_by("message_id")
    assert back.num_rows == expected.num_rows
    assert back.schema.names == expected.schema.names
    assert (
        back.column("Values").to_pylist()
        == expected.sort_by("message_id").column("Values").to_pylist()
    )


def test_format_zarr_on_directory_without_suffix(tmp_path):
    store = tmp_path / "plain"
    shutil.copytree(STORES / "pm180_v3.zarr", store)
    reader = gribtoarrow.open(store, format="zarr")
    assert isinstance(reader, ZarrReader)
    assert reader.to_table().equals(ZarrReader(STORES / "pm180_v3.zarr").to_table())


def test_zarr_url_round_trip():
    with RangeServer(served("pm180_v3")) as server:
        table = gribtoarrow.open(server.base + "/z/zarr.json").to_table(max_workers=4)
    assert table.equals(gribtoarrow.open(STORES / "pm180_v3.zarr").to_table())


def test_bytes_with_zarr_format_is_rejected():
    with pytest.raises(ValueError, match="needs a store path or URL"):
        gribtoarrow.open(b"GRIB", format="zarr")
