"""`ZarrReader` on the CF fixture stores (tests/data/zarr/stores): fields, decoded coordinates, selection, caching,
the shared `_BaseReader` machinery, and bit-identical values against what xarray decodes (expected/*.bin)."""

import array
import datetime
import itertools
import json
import math
import shutil
import struct
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
from rangeserver import RangeServer

from gribtoarrow import _core
from gribtoarrow._stores import HttpStore, LocalStore
from gribtoarrow._zarr import ZarrField, ZarrReader

pytestmark = pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")

STORES = Path(__file__).parent / "data" / "zarr" / "stores"
EXPECTED = STORES / "expected"
D = datetime.datetime

#: store -> {variable path: expected json key}; every store but the HRRR like one opens without help
PLAIN = ["era5_like_v2", "wb2_like_lonlat_v2", "pm180_v3", "sharded_v3", "curvilinear_v2", "packed_int16_v2"]
ALL = [*PLAIN, "hrrr_like_nested_v2"]


def expected(stem):
    return json.loads((EXPECTED / f"{stem}.json").read_text())


def expected_bin(stem, path):
    name = f"{stem}.{path.replace('/', '__')}.bin"
    values = array.array("d")
    values.frombytes((EXPECTED / name).read_bytes())
    return values


def hrrr_coords():
    """The latitude / longitude of the 20 x 30 Lambert grid, as the HRRR like store lacks them."""
    cur = expected("curvilinear_v2")["coords"][""]
    return {"latitude": sum(cur["latitude"]["values"], []), "longitude": sum(cur["longitude"]["values"], [])}


def open_store(stem, **kwargs):
    if stem == "hrrr_like_nested_v2":
        kwargs.setdefault("coords", hrrr_coords())
    return ZarrReader(STORES / f"{stem}.zarr", **kwargs)


def same_bits(values: pa.ChunkedArray | pa.Array, want: array.array) -> bool:
    """Values (null -> NaN) equal the float64 expected values bit for bit (all NaNs count as the same)."""
    got = pc.fill_null(values, math.nan).to_pylist()
    if len(got) != len(want):
        return False
    for a, b in zip(got, want):
        if math.isnan(a) or math.isnan(b):
            if not (math.isnan(a) and math.isnan(b)):
                return False
        elif struct.pack("<d", a) != struct.pack("<d", b):
            return False
    return True


def variable_values(reader, path):
    """The Values of every field of a variable, concatenated in field order (= the C order of its dimensions)."""
    tables = [f.get_data() for f in reader if f.path == path]
    return pa.concat_tables(tables).column("Values")


@pytest.mark.parametrize("stem", ALL)
def test_values_are_bit_identical_to_xarray(stem):
    reader = open_store(stem)
    meta = expected(stem)
    fields = [v for v in meta["variables"].values() if len(v["dims"]) >= 2]
    assert sorted(reader.variables) == sorted(v for v, m in meta["variables"].items() if m["dims"])
    for path, var in meta["variables"].items():
        if not var["dims"]:
            assert path not in reader.variables  # scalar grid mapping variable: not a field
            continue
        want = expected_bin(stem, path)
        assert len(want) == math.prod(var["shape"])
        assert same_bits(variable_values(reader, path), want), path
    assert fields


@pytest.mark.parametrize("stem", ALL)
def test_null_count_matches_xarray_nans(stem):
    reader = open_store(stem)
    for path, var in expected(stem)["variables"].items():
        if var["dims"]:
            assert variable_values(reader, path).null_count == var["nan_count"], path


@pytest.mark.parametrize("stem", ALL)
def test_schema_and_field_counts(stem):
    reader = open_store(stem)
    meta = expected(stem)
    fields = list(reader)
    for field in fields:
        assert isinstance(field, ZarrField)
    for path, var in meta["variables"].items():
        if var["dims"]:
            assert sum(1 for f in fields if f.path == path) == math.prod(var["shape"][:-2]), path
    table = fields[0].get_data()
    assert table.schema == pa.schema(
        [("Latitudes", pa.float64()), ("Longitudes", pa.float64()), ("Values", pa.float64())]
    )


def test_schema_equals_grib_get_data():
    from gribtoarrow import GribReader

    grib = next(iter(GribReader(str(Path(__file__).parent / "ecmwfaifs0h.grib")))).get_data()
    zarr = next(iter(open_store("era5_like_v2"))).get_data()
    assert grib.schema == zarr.schema


# ---- per store: fields and coordinates ---------------------------------------------------------------------------


def test_era5_like_fields_and_times():
    reader = open_store("era5_like_v2")
    assert reader.zarr_format == 2
    assert reader.variables == ["2m_temperature", "temperature"]
    fields = list(reader)
    assert len(fields) == 8
    t2m = [f for f in fields if f.variable == "2m_temperature"]
    assert [f.valid_time for f in t2m] == [D(2020, 6, 1, 0), D(2020, 6, 1, 6)]
    assert t2m[0].level is None and t2m[0].member is None and t2m[0].step is None and t2m[0].reference_time is None
    assert t2m[0].units == "K"
    temp = [f for f in fields if f.variable == "temperature"]
    assert [(f.valid_time, f.level) for f in temp] == [
        (D(2020, 6, 1, 0), 1000.0),
        (D(2020, 6, 1, 0), 500.0),
        (D(2020, 6, 1, 0), 250.0),
        (D(2020, 6, 1, 6), 1000.0),
        (D(2020, 6, 1, 6), 500.0),
        (D(2020, 6, 1, 6), 250.0),
    ]
    assert temp[0].level_type == "level"
    assert len({f.grid_id for f in fields}) == 1
    data = t2m[0].get_data()
    assert data.num_rows == 37 * 72
    # latitude major, 90 -> -90, longitude 0..355
    assert data.column("Latitudes")[0].as_py() == 90.0 and data.column("Latitudes")[72].as_py() == 85.0
    assert data.column("Longitudes").to_pylist()[:3] == [0.0, 5.0, 10.0]


def test_missing_chunk_gives_nulls():
    reader = open_store("era5_like_v2")
    second = [f for f in reader if f.variable == "2m_temperature"][1]
    values = second.get_data().column("Values")
    assert values.null_count == values.length() == 37 * 72  # chunk 2m_temperature/1.0.0 is deleted
    first = [f for f in open_store("era5_like_v2") if f.variable == "2m_temperature"][0]
    assert first.get_data().column("Values").null_count == 0


def test_all_chunks_missing_in_a_copy(tmp_path):
    target = tmp_path / "copy.zarr"
    shutil.copytree(STORES / "packed_int16_v2.zarr", target)
    for chunk in (target / "temperature_packed").glob("[0-9]*"):
        chunk.unlink()
    reader = ZarrReader(target)
    for field in reader:
        values = field.get_data().column("Values")
        assert values.null_count == values.length()


def test_wb2_dims_longitude_before_latitude():
    reader = open_store("wb2_like_lonlat_v2")
    fields = list(reader)
    static = [f for f in fields if f.variable == "land_sea_mask"]
    assert len(static) == 1 and static[0].valid_time is None
    t2m = [f for f in fields if f.variable == "2m_temperature"]
    assert [f.valid_time for f in t2m] == [D(2021, 1, 1, 0), D(2021, 1, 1, 6)]
    data = t2m[0].get_data()
    lons = data.column("Longitudes").to_pylist()
    lats = data.column("Latitudes").to_pylist()
    assert lons[0] == lons[31] == 0.0 and lons[32] == 5.625  # longitude major: the stored dimension order
    assert lats[:2] == [-87.1875, -81.5625] and lats[32] == -87.1875
    assert len(data) == 64 * 32


def test_pm180_lead_times_and_valid_time():
    reader = open_store("pm180_v3")
    assert reader.zarr_format == 3
    fields = list(reader)
    assert [(f.reference_time, f.valid_time, f.step) for f in fields] == [
        (D(2026, 11, 30, 0), D(2026, 11, 30, 0), 0),
        (D(2026, 11, 30, 0), D(2026, 11, 30, 6), 6),
        (D(2026, 11, 30, 12), D(2026, 11, 30, 12), 0),
        (D(2026, 11, 30, 12), D(2026, 11, 30, 18), 6),
    ]
    data = fields[0].get_data()
    assert min(data.column("Longitudes").to_pylist()) == -180.0
    assert data.column("Latitudes")[0].as_py() == -90.0


def test_sharded_fill_and_whole_shard_read():
    reader = open_store("sharded_v3")
    fields = list(reader)
    assert [f.valid_time for f in fields] == [D(2020, 1, 1, h) for h in (0, 6, 12, 18)]
    # the inner chunk (time 1, lat 0..17, lon 0..35) is absent: 18 * 36 nulls
    assert fields[1].get_data().column("Values").null_count == 18 * 36
    assert fields[1].get_data().column("Latitudes")[0].as_py() == 87.5


def test_curvilinear_2d_coordinates():
    reader = open_store("curvilinear_v2")
    assert reader.variables == ["2m_temperature", "surface_pressure"]  # lambert_conformal_conic is skipped
    cur = expected("curvilinear_v2")["coords"][""]
    lat, lon = sum(cur["latitude"]["values"], []), sum(cur["longitude"]["values"], [])
    field = next(iter(reader))
    data = field.get_data()
    assert data.column("Latitudes").to_pylist() == lat
    assert data.column("Longitudes").to_pylist() == lon
    assert [f.valid_time for f in reader if f.variable == "surface_pressure"] == [D(2024, 6, 1, h) for h in range(3)]


def test_packed_int16_decodes_to_float64_with_members_and_levels():
    reader = open_store("packed_int16_v2")
    fields = list(reader)
    assert len(fields) == 6
    assert [(f.member, f.level) for f in fields] == [(m, lv) for m in (0, 1, 2) for lv in (500.0, 850.0)]
    assert fields[0].valid_time is None
    assert fields[0].get_data().schema.field("Values").type == pa.float64()


def test_hrrr_like_needs_coords():
    with pytest.raises(ValueError, match="coords="):
        ZarrReader(STORES / "hrrr_like_nested_v2.zarr")
    with pytest.raises(ValueError, match="600"):
        ZarrReader(STORES / "hrrr_like_nested_v2.zarr", coords={"latitude": [1.0] * 5, "longitude": [1.0] * 5})
    reader = open_store("hrrr_like_nested_v2")
    assert sorted(f.variable for f in reader) == ["HAIL_max_fcst", "TMP"]
    field = next(f for f in open_store("hrrr_like_nested_v2") if f.variable == "TMP")
    assert field.valid_time == D(2026, 12, 6)
    assert field.path == "2m_above_ground/TMP/2m_above_ground/TMP"
    data = field.get_data()
    assert data.column("Latitudes").to_pylist() == hrrr_coords()["latitude"]


def test_hrrr_coords_as_table_and_nested_lists():
    cur = expected("curvilinear_v2")["coords"][""]
    nested = {"lat": cur["latitude"]["values"], "lon": cur["longitude"]["values"]}
    a = ZarrReader(STORES / "hrrr_like_nested_v2.zarr", coords=nested).to_table(max_workers=1)
    b = ZarrReader(STORES / "hrrr_like_nested_v2.zarr", coords=pa.table(hrrr_coords())).to_table(max_workers=1)
    assert a.equals(b)


def test_hrrr_variable_and_group_selection():
    by_leaf = open_store("hrrr_like_nested_v2", variables="TMP")
    assert by_leaf.variables == ["2m_above_ground/TMP/2m_above_ground/TMP"]
    by_group_name = open_store("hrrr_like_nested_v2", variables=["0.1_sigma_level/HAIL_max_fcst"])
    assert [f.variable for f in by_group_name] == ["HAIL_max_fcst"]
    by_group = open_store("hrrr_like_nested_v2", group="2m_above_ground/TMP")
    assert by_group.variables == ["2m_above_ground/TMP/2m_above_ground/TMP"]
    with pytest.raises(KeyError, match="nope"):
        open_store("hrrr_like_nested_v2", variables=["nope"])


# ---- where / sel -------------------------------------------------------------------------------------------------


def test_where_reads_nothing():
    reader = open_store("era5_like_v2")
    reader.store.stats.reset()
    chosen = list(reader.where(variable="temperature", level=500, valid_time=slice(D(2020, 6, 1, 3), None)))
    assert [(f.variable, f.level, f.valid_time) for f in chosen] == [("temperature", 500.0, D(2020, 6, 1, 6))]
    assert reader.store.stats.requests == 0  # enumeration and filtering touch no chunk
    assert chosen[0].get_data().num_rows == 37 * 72


def test_where_member_units_and_raw_keys():
    reader = open_store("packed_int16_v2")
    assert [f.member for f in reader.where(member=[0, 2], level=850)] == [0, 2]
    assert len(list(open_store("packed_int16_v2").where(units="K"))) == 6
    assert len(list(open_store("packed_int16_v2").where(number=1, level=500))) == 1  # dimension name as a key
    assert len(list(open_store("era5_like_v2").where(variable="2m_temperature", time=D(2020, 6, 1, 6)))) == 1


def test_where_pm180_reference_time_and_step():
    reader = open_store("pm180_v3")
    assert [f.valid_time for f in reader.where(step=6, reference_time=D(2026, 11, 30, 12))] == [D(2026, 11, 30, 18)]


def test_sel_by_dimension_values():
    reader = open_store("era5_like_v2").sel(time=D(2020, 6, 1, 6), level=[500, 250])
    assert [(f.variable, f.level) for f in reader] == [("2m_temperature", None), ("temperature", 500.0), ("temperature", 250.0)]
    by_slice = open_store("era5_like_v2").sel(time=slice("2020-06-01T00:00:00", "2020-06-01T00:00:00"))
    assert {f.valid_time for f in by_slice} == {D(2020, 6, 1, 0)}
    assert len(list(by_slice)) == 4
    lead = open_store("pm180_v3").sel(lead_time=datetime.timedelta(hours=6), init_time="2026-11-30T12:00:00")
    assert [f.valid_time for f in lead] == [D(2026, 11, 30, 18)]
    with pytest.raises(ValueError, match="nope"):
        open_store("era5_like_v2").sel(nope=1)
    assert list(open_store("era5_like_v2").sel(level=12345)) != []  # variables without a level are unaffected


def test_sel_then_where_values_match():
    reader = open_store("era5_like_v2").sel(level=500).where(variable="temperature")
    table = pa.concat_tables(f.get_data() for f in reader)
    want = expected_bin("era5_like_v2", "temperature")
    per_field = 37 * 72
    # time 0 level 500, then time 1 level 500
    assert same_bits(table.column("Values").slice(0, per_field), want[per_field : 2 * per_field])
    assert same_bits(table.column("Values").slice(per_field, per_field), want[4 * per_field : 5 * per_field])


# ---- cache -------------------------------------------------------------------------------------------------------


def test_levels_of_one_3d_chunk_are_fetched_once():
    reader = open_store("era5_like_v2")
    stats = reader.store.stats
    fields = [f for f in reader.where(variable="temperature", valid_time=D(2020, 6, 1, 0))]
    assert len(fields) == 3
    stats.reset()
    fields[0].get_data()
    first = stats.requests
    assert first == 1
    fields[1].get_data()
    fields[2].get_data()
    fields[0].get_data()
    assert stats.requests == first  # all three levels live in one chunk, which is cached
    assert reader.cache_info()["hits"] >= 3


def test_cache_is_bounded_and_evicts():
    reader = open_store("era5_like_v2", cache_bytes=1)  # nothing fits: every read fetches again
    fields = [f for f in reader if f.variable == "temperature"][:2]
    reader.store.stats.reset()
    fields[0].get_data()
    fields[0].get_data()
    assert reader.store.stats.requests == 2
    assert reader.cache_info()["bytes"] == 0


def test_concurrent_reads_of_one_chunk_fetch_it_once():
    from concurrent.futures import ThreadPoolExecutor

    reader = open_store("era5_like_v2")
    fields = [f for f in reader.where(variable="temperature", valid_time=D(2020, 6, 1, 0))]
    reader.store.stats.reset()
    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(lambda f: f.get_data(), fields * 4))
    assert reader.store.stats.requests == 1
    assert len(results) == 12


# ---- the shared machinery ----------------------------------------------------------------------------------------


@pytest.mark.parametrize("stem", ALL)
def test_to_table_serial_equals_parallel(stem):
    one = open_store(stem).to_table(max_workers=1)
    four = open_store(stem).to_table(max_workers=4)
    assert one.equals(four)
    assert one.column("message_id").to_pylist() == sorted(one.column("message_id").to_pylist())


def test_to_table_columns():
    table = open_store("pm180_v3").to_table(max_workers=2)
    assert table.column_names == [
        "message_id",
        "shortName",
        "parameterId",
        "step",
        "level",
        "typeOfLevel",
        "datetime",
        "Latitudes",
        "Longitudes",
        "Values",
    ]
    assert table.schema.field("shortName").type == pa.dictionary(pa.int8(), pa.string())
    assert table.schema.field("datetime").type == pa.timestamp("us")
    assert table.num_rows == 4 * 37 * 72
    assert set(table.column("step").to_pylist()) == {0, 6}
    assert table.column("parameterId").null_count == table.num_rows


def test_to_table_level_type_follows_the_coordinates():
    assert open_store("era5_like_v2").to_table().schema.field("level").type == pa.int64()  # hPa levels are whole
    assert open_store("era5_like_v2").to_table().column("level").null_count == 2 * 37 * 72  # 2 m temperature has none


def test_to_table_concat_equals_per_field():
    reader = open_store("era5_like_v2")
    whole = reader.to_table(max_workers=3)
    pieces = pa.concat_tables(reader._field_table(f, False) for f in open_store("era5_like_v2"))
    assert whole.equals(pieces)


def test_empty_selection():
    table = open_store("era5_like_v2").where(variable="nope").to_table()
    assert table.num_rows == 0 and "Values" in table.column_names


def test_map_and_iteration_restart():
    reader = open_store("era5_like_v2").where(variable="2m_temperature")
    assert list(reader.map(lambda f: f.valid_time, max_workers=3)) == [D(2020, 6, 1, 0), D(2020, 6, 1, 6)]
    assert len(list(reader)) == len(list(reader)) == 2


def test_to_parquet_round_trip(tmp_path):
    reader = open_store("pm180_v3")
    want = reader.to_table(max_workers=1)
    result = open_store("pm180_v3").to_parquet(tmp_path / "ds", max_workers=3)
    assert result.messages == 4 and result.rows == want.num_rows
    got = pq.read_table(tmp_path / "ds").sort_by("message_id")
    ordered = want.sort_by("message_id")
    for name in ("message_id", "step", "datetime", "Latitudes", "Longitudes", "Values"):
        assert got.column(name).to_pylist() == ordered.column(name).to_pylist(), name


def test_to_parquet_partitioned_and_single_file(tmp_path):
    result = open_store("packed_int16_v2").to_parquet(tmp_path / "p", partition_by=["units"], max_workers=2)
    assert result.messages == 6
    assert (tmp_path / "p" / "units=K").is_dir()
    single = open_store("packed_int16_v2").to_parquet(tmp_path / "one.parquet", single_file=True)
    assert pq.read_table(single.path).num_rows == 6 * 20 * 30
    normalized = open_store("era5_like_v2").to_parquet(tmp_path / "n", layout="normalized")
    assert normalized.messages == 8
    empty = open_store("era5_like_v2").where(variable="nope").to_parquet(tmp_path / "e.parquet", single_file=True)
    assert pq.read_table(empty.path).num_rows == 0


def test_locations_are_not_implemented_yet():
    reader = open_store("era5_like_v2")
    with pytest.raises(NotImplementedError, match="T2.6"):
        reader.with_locations(pa.table({"lat": [1.0], "lon": [2.0]}))
    with pytest.raises(NotImplementedError, match="T2.6"):
        next(iter(reader)).get_data_with_locations()


def test_arrow_c_stream():
    field = next(iter(open_store("era5_like_v2")))
    assert pa.table(field).equals(field.get_data())


# ---- other stores: http, store objects, metadata discovery ---------------------------------------------------------


def served_files(root: Path, prefix="/z") -> dict[str, bytes]:
    return {f"{prefix}/{p.relative_to(root).as_posix()}": p.read_bytes() for p in root.rglob("*") if p.is_file()}


@pytest.mark.parametrize("stem", ["era5_like_v2", "sharded_v3"])
def test_http_store_gives_the_same_table(stem):
    local = open_store(stem).to_table(max_workers=1)
    with RangeServer(served_files(STORES / f"{stem}.zarr")) as server:
        via_url = ZarrReader(server.base + "/z")
        assert isinstance(via_url.store, HttpStore)
        assert via_url.to_table(max_workers=4).equals(local)
        paths = {path for path, _ in server.requests}
        assert "/z/.zmetadata" in paths or "/z/zarr.json" in paths
        assert via_url.store.stats.requests > 0


def test_store_object_and_missing_chunk_over_http():
    files = served_files(STORES / "era5_like_v2.zarr")
    del files["/z/temperature/0.0.0.0"]
    with RangeServer(files) as server:
        reader = ZarrReader(HttpStore(server.base + "/z"))
        temp = [f for f in reader if f.variable == "temperature"]
        assert temp[0].get_data().column("Values").null_count == 37 * 72
        assert temp[3].get_data().column("Values").null_count == 0


def test_local_store_object():
    reader = ZarrReader(LocalStore(STORES / "packed_int16_v2.zarr"))
    assert reader.variables == ["temperature_packed"]


def strip_consolidated(src: Path, dst: Path):
    shutil.copytree(src, dst)
    (dst / ".zmetadata").unlink(missing_ok=True)
    root = dst / "zarr.json"
    if root.exists():
        document = json.loads(root.read_text())
        document.pop("consolidated_metadata", None)
        root.write_text(json.dumps(document))


@pytest.mark.parametrize("stem", ["era5_like_v2", "pm180_v3", "hrrr_like_nested_v2"])
def test_walks_the_store_without_consolidated_metadata(stem, tmp_path):
    strip_consolidated(STORES / f"{stem}.zarr", tmp_path / "plain.zarr")
    kwargs = {"coords": hrrr_coords()} if stem.startswith("hrrr") else {}
    walked = ZarrReader(tmp_path / "plain.zarr", **kwargs)
    assert walked.to_table(max_workers=1).equals(open_store(stem).to_table(max_workers=1))


def test_not_listable_without_consolidated_metadata(tmp_path):
    strip_consolidated(STORES / "era5_like_v2.zarr", tmp_path / "plain.zarr")
    files = served_files(tmp_path / "plain.zarr")
    with RangeServer(files) as server, pytest.raises(ValueError, match="consolidate"):
        ZarrReader(server.base + "/z")


def test_not_a_zarr_store(tmp_path):
    with pytest.raises(ValueError, match="Not a Zarr store"):
        ZarrReader(tmp_path)


def test_unsupported_calendar_is_rejected(tmp_path):
    target = tmp_path / "cal.zarr"
    shutil.copytree(STORES / "era5_like_v2.zarr", target)
    document = json.loads((target / ".zmetadata").read_text())
    document["metadata"]["time/.zattrs"]["calendar"] = "noleap"
    (target / ".zmetadata").write_text(json.dumps(document))
    with pytest.raises(ValueError, match="calendar 'noleap'"):
        ZarrReader(target)


def test_group_argument_limits_the_arrays():
    reader = open_store("hrrr_like_nested_v2", group="0.1_sigma_level")
    assert [f.variable for f in reader] == ["HAIL_max_fcst"]


# ---- spatially chunked arrays (hand made, uncompressed v2) ---------------------------------------------------------


def write_array(root: Path, name: str, data: list, shape, chunks, dims, dtype="<f4", attrs=None):
    """An uncompressed Zarr v2 array; ``data`` is flat in C order."""
    code = {"<f4": "f", "<f8": "d", "<i8": "q"}[dtype]
    directory = root / name
    directory.mkdir(parents=True, exist_ok=True)
    meta = {
        "shape": list(shape),
        "chunks": list(chunks),
        "dtype": dtype,
        "fill_value": None,
        "order": "C",
        "filters": None,
        "dimension_separator": ".",
        "compressor": None,
        "zarr_format": 2,
    }
    (directory / ".zarray").write_text(json.dumps(meta))
    (directory / ".zattrs").write_text(json.dumps({**(attrs or {}), "_ARRAY_DIMENSIONS": list(dims)}))

    def at(index):
        n = 0
        for i, s in zip(index, shape):
            n = n * s + i
        return data[n]

    grid = [-(-s // c) for s, c in zip(shape, chunks)]
    for coords in itertools.product(*[range(g) for g in grid]):
        values = []
        for local in itertools.product(*[range(c) for c in chunks]):
            index = [k * c + i for k, c, i in zip(coords, chunks, local)]
            values.append(at(index) if all(i < s for i, s in zip(index, shape)) else 0)
        (directory / ".".join(map(str, coords))).write_bytes(struct.pack(f"<{len(values)}{code}", *values))


@pytest.mark.parametrize(
    ("dims", "chunks"),
    [
        (("time", "latitude", "longitude"), (1, 2, 3)),
        (("time", "latitude", "longitude"), (2, 5, 4)),
        (("time", "longitude", "latitude"), (1, 3, 2)),
        (("latitude", "time", "longitude"), (2, 1, 3)),
        (("longitude", "latitude", "time"), (3, 2, 1)),
    ],
)
def test_spatially_chunked_arrays(tmp_path, dims, chunks):
    sizes = {"time": 2, "latitude": 5, "longitude": 7}
    shape = [sizes[d] for d in dims]
    lat = [10.0 + i for i in range(5)]
    lon = [100.0 + i * 2 for i in range(7)]
    data = [float(i) + 0.5 for i in range(math.prod(shape))]
    root = tmp_path / "chunked.zarr"
    root.mkdir()
    (root / ".zgroup").write_text('{"zarr_format": 2}')
    write_array(root, "v", data, shape, chunks, dims, attrs={"units": "m"})
    write_array(root, "latitude", lat, [5], [2], ["latitude"], "<f8", {"units": "degrees_north"})
    write_array(root, "longitude", lon, [7], [3], ["longitude"], "<f8", {"units": "degrees_east"})
    write_array(root, "time", [0, 6], [2], [2], ["time"], "<i8", {"units": "hours since 2000-01-01"})
    reader = ZarrReader(root)  # no .zmetadata: the store is walked
    assert reader.variables == ["v"]
    fields = list(reader)
    assert [f.valid_time for f in fields] == [D(2000, 1, 1), D(2000, 1, 1, 6)]
    spatial = [d for d in dims if d != "time"]
    for t, field in enumerate(fields):
        table = field.get_data()
        want, glat, glon = [], [], []
        for a, b in itertools.product(range(sizes[spatial[0]]), range(sizes[spatial[1]])):
            index = {spatial[0]: a, spatial[1]: b, "time": t}
            n = 0
            for d in dims:
                n = n * sizes[d] + index[d]
            want.append(data[n])
            glat.append(lat[index["latitude"]])
            glon.append(lon[index["longitude"]])
        assert table.column("Values").to_pylist() == want
        assert table.column("Latitudes").to_pylist() == glat
        assert table.column("Longitudes").to_pylist() == glon
