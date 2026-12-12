"""More of ``open_table`` and the normalized fast path (issue #43, phase 3): partitions, geometry and H3 columns in
``grid/``, the ways of naming a directory, bad directories, masked points, settings and ``where`` / ``keep=``.

Compared with the long layout of the same file. No numpy / tzfpy / xarray / rasterio at module level.
"""

import os
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

import gribtoarrow
from gribtoarrow import GribReader, TableReader, open_table

HERE = Path(__file__).resolve().parent
AIFS = HERE / "ecmwfaifs6h.grib"
MULTI = HERE / "multi_version_multi_grids.grib"
MISSING = HERE / "missing_values.grib"


def canon(table: pa.Table) -> pa.Table:
    """Dictionary columns as their values, rows sorted (the files of a directory are listed in any order)."""
    for i, field in enumerate(table.schema):
        if pa.types.is_dictionary(field.type):
            table = table.set_column(i, field.name, table.column(i).cast(field.type.value_type))
    return table.sort_by([(name, "ascending") for name in table.column_names])


def add_tag(directory, skip=("grid", "grids")):
    """A column ``tag`` (from ``step``) in every Parquet file of ``directory`` but those of ``skip``: a column which
    the export does not write, so that ``keep=`` can carry it."""
    for root, _, names in os.walk(directory):
        if os.path.basename(root) in skip:
            continue
        for name in names:
            if name.endswith(".parquet"):
                path = os.path.join(root, name)
                table = pq.read_table(path)
                tag = pc.cast(pc.cast(table["step"], pa.int64()), pa.string())
                pq.write_table(table.append_column("tag", pc.binary_join_element_wise("t", tag, "")), path)


def same_columns(a: pa.Table, b: pa.Table) -> None:
    assert sorted(a.column_names) == sorted(b.column_names)
    b = b.select(a.column_names)
    assert canon(a).equals(canon(b))


# ---- partitions, geometry and H3 in the normalized layout -------------------------------------------------------------


def test_normalized_partitioned_export_equals_the_long_export(tmp_path):
    GribReader(str(AIFS)).to_parquet(str(tmp_path / "norm"), layout="normalized", partition_by=["shortName"])
    GribReader(str(AIFS)).to_parquet(str(tmp_path / "long"), partition_by=["shortName"])
    normalized = open_table(tmp_path / "norm")
    long = open_table(tmp_path / "long")
    result = normalized.to_table()
    assert normalized._catalogue is not None
    assert len(normalized) == len(long)
    same_columns(result, long.to_table())
    same_columns(result, GribReader(str(AIFS)).to_table())


@pytest.mark.parametrize("source", [MULTI, AIFS], ids=lambda p: p.stem)
def test_normalized_geometry_in_grid_equals_the_long_export(tmp_path, source):
    GribReader(str(source)).to_parquet(str(tmp_path / "norm"), layout="normalized", geometry="wkb")
    GribReader(str(source)).to_parquet(str(tmp_path / "long"), geometry="wkb")
    normalized = open_table(tmp_path / "norm")
    long = open_table(tmp_path / "long")
    same_columns(normalized.to_table(), long.to_table())
    assert normalized._catalogue is not None
    assert normalized.where(variable=next(iter(normalized)).variable).to_table().num_rows > 0


@pytest.mark.parametrize("source", [MULTI, AIFS], ids=lambda p: p.stem)
def test_normalized_h3_in_grid_equals_the_long_export(tmp_path, source):
    GribReader(str(source)).to_parquet(str(tmp_path / "norm"), layout="normalized", h3_resolution=3)
    GribReader(str(source)).to_parquet(str(tmp_path / "long"), h3_resolution=3)
    normalized = open_table(tmp_path / "norm")
    long = open_table(tmp_path / "long")
    same_columns(normalized.to_table(), long.to_table())
    assert normalized._catalogue is not None


# ---- the ways of naming a normalized directory -------------------------------------------------------------------------


def test_normalized_dir_as_str_path_and_through_open(tmp_path):
    GribReader(str(AIFS)).to_parquet(str(tmp_path / "norm"), layout="normalized")
    expected = canon(GribReader(str(AIFS)).to_table())
    for source in (str(tmp_path / "norm"), tmp_path / "norm"):
        reader = open_table(source)
        same_columns(reader.to_table(), expected)
        assert reader._catalogue is not None
    for source in (str(tmp_path / "norm"), tmp_path / "norm"):
        reader = gribtoarrow.open(source)
        assert isinstance(reader, TableReader)
        same_columns(reader.to_table(), expected)
        assert reader._catalogue is not None
    same_columns(gribtoarrow.open(str(tmp_path / "norm"), format="table").to_table(), expected)


def test_single_parquet_file_as_str_through_open(tmp_path):
    GribReader(str(AIFS)).to_parquet(str(tmp_path / "single.parquet"), single_file=True)
    expected = canon(GribReader(str(AIFS)).to_table())
    reader = gribtoarrow.open(str(tmp_path / "single.parquet"))
    assert isinstance(reader, TableReader)
    assert reader._catalogue is None
    same_columns(reader.to_table(), expected)


def test_format_table_with_bytes_or_a_url_raises():
    data = (AIFS).read_bytes()
    with pytest.raises(ValueError, match="table"):
        gribtoarrow.open(data, format="table")
    with pytest.raises(ValueError, match="table"):
        gribtoarrow.open(memoryview(data), format="table")
    with pytest.raises(ValueError, match="URL"):
        gribtoarrow.open("https://example.com/data/", format="table")
    with pytest.raises(ValueError, match="URL"):
        gribtoarrow.open("s3://bucket/export.parquet", format="table")


def test_a_directory_with_no_parquet_files_is_not_a_table(tmp_path):
    empty = tmp_path / "empty"
    empty.mkdir()
    # no files at all: open_table reads nothing, which is an error from reading (no columns), not an empty table
    with pytest.raises(ValueError, match="lacks columns"):
        open_table(empty).to_table()
    with pytest.raises(ValueError, match="Cannot tell"):
        gribtoarrow.open(empty)
    # other files: they are not Parquet, so the directory is not a table for open()
    (empty / "notes.txt").write_text("nothing here")
    with pytest.raises(ValueError, match="Cannot tell"):
        gribtoarrow.open(empty)
    with pytest.raises(pa.ArrowInvalid):
        open_table(empty).to_table()


def test_grid_without_values_is_not_a_normalized_export(tmp_path):
    GribReader(str(AIFS)).to_parquet(str(tmp_path / "norm"), layout="normalized")
    only_grid = tmp_path / "only_grid"
    (only_grid / "grid").mkdir(parents=True)
    for f in (tmp_path / "norm" / "grid").iterdir():
        (only_grid / "grid" / f.name).write_bytes(f.read_bytes())
    with pytest.raises(ValueError, match="has grid/ but no values/"):
        open_table(only_grid).to_table()
    only_values = tmp_path / "only_values"
    (only_values / "values").mkdir(parents=True)
    for f in (tmp_path / "norm" / "values").iterdir():
        (only_values / "values" / f.name).write_bytes(f.read_bytes())
    with pytest.raises(ValueError, match="has values/ but no grid/"):
        open_table(only_values).to_table()


# ---- where and keep= on the normalized input equal the long input -------------------------------------------------------


def stations(n=40):
    lats = [45.0 + 0.5 * i for i in range(n)]
    lons = [-10.0 + 0.7 * i for i in range(n)]
    return pa.table({"name": [f"s{i}" for i in range(n)], "lat": lats, "lon": lons})


@pytest.mark.parametrize("source", [AIFS, MULTI], ids=lambda p: p.stem)
def test_where_and_keep_on_normalized_equal_the_long_input(tmp_path, source):
    GribReader(str(source)).to_parquet(str(tmp_path / "norm"), layout="normalized")
    GribReader(str(source)).to_parquet(str(tmp_path / "long"))
    add_tag(tmp_path / "norm")
    add_tag(tmp_path / "long")
    variable = next(iter(open_table(tmp_path / "long"))).variable
    points = stations()
    # (radius=: MULTI has the same coordinates on two earth shapes; the layouts record that differently, see
    # tests/test_table_metadata.py, and this test is about where= and keep=)
    a = open_table(tmp_path / "norm", keep=["tag"], radius=6371.229).where(variable=variable)
    b = open_table(tmp_path / "long", keep=["tag"], radius=6371.229).where(variable=variable)
    a = a.with_locations(points, nearest="valid").to_table()
    b = b.with_locations(points, nearest="valid").to_table()
    assert "tag" in a.column_names
    same_columns(a, b)
    assert a.num_rows > 0


def test_keep_on_normalized_full_table_equals_long(tmp_path):
    GribReader(str(AIFS)).to_parquet(str(tmp_path / "norm"), layout="normalized")
    GribReader(str(AIFS)).to_parquet(str(tmp_path / "long"))
    add_tag(tmp_path / "norm")
    add_tag(tmp_path / "long")
    a = open_table(tmp_path / "norm", keep=["tag"]).with_locations(stations(10)).to_table()
    b = open_table(tmp_path / "long", keep=["tag"]).with_locations(stations(10)).to_table()
    assert "tag" in a.column_names
    same_columns(a, b)


# ---- masked points in a normalized export ----------------------------------------------------------------------------


def test_masked_points_are_nulls_in_a_normalized_export(tmp_path):
    GribReader(str(MISSING)).to_parquet(str(tmp_path / "norm"), layout="normalized")
    GribReader(str(MISSING)).to_parquet(str(tmp_path / "long"))
    expected = GribReader(str(MISSING)).to_table()
    assert expected["Values"].null_count > 0
    result = open_table(tmp_path / "norm").to_table()
    assert result["Values"].null_count == expected["Values"].null_count
    same_columns(result, expected)
    same_columns(result, open_table(tmp_path / "long").to_table())


def test_nearest_valid_skips_masked_points_of_a_normalized_export(tmp_path):
    GribReader(str(MISSING)).to_parquet(str(tmp_path / "norm"), layout="normalized")
    reader = open_table(tmp_path / "norm")
    table = reader.to_table()
    lat = table["Latitudes"].to_pylist()
    lon = table["Longitudes"].to_pylist()
    values = table["Values"].to_pylist()
    masked = [i for i, v in enumerate(values) if v is None]
    assert masked, "the file has masked points"
    # a station on top of a masked point: the nearest valid value is some other point's, never a null
    i = masked[0]
    points = pa.table({"name": ["m"], "lat": [lat[i]], "lon": [lon[i]]})
    located = open_table(tmp_path / "norm").where(variable=next(iter(reader)).variable).with_locations(
        points, nearest="valid"
    ).to_table()
    assert located["value"].null_count == 0
    assert located["value"].to_pylist()[0] is not None


# ---- settings(...) applied to open_table output --------------------------------------------------------------------------


def test_settings_names_v1_apply_to_open_table(tmp_path):
    GribReader(str(AIFS)).to_parquet(str(tmp_path / "norm"), layout="normalized")
    with gribtoarrow.settings(names="v1"):
        reader = open_table(tmp_path / "norm")
        result = reader.to_table()
        expected = GribReader(str(AIFS)).to_table(names="v1")
    same_columns(result, expected)
    assert "Values" not in result.column_names or "value" in result.column_names


def test_settings_names_v1_and_longitudes_file_apply_to_open_table(tmp_path):
    GribReader(str(MULTI)).to_parquet(str(tmp_path / "norm"), layout="normalized")
    GribReader(str(MULTI)).to_parquet(str(tmp_path / "long"))
    with gribtoarrow.settings(names="v1", longitudes="file"):
        result = open_table(tmp_path / "norm").to_table()
        expected = open_table(tmp_path / "long").to_table()
    same_columns(result, expected)
