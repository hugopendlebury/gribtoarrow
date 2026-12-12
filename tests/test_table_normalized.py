"""``open_table`` and the normalized-layout fast path of ``TableReader`` (issue #43, phase 3).

A directory written by ``to_parquet(layout="normalized")`` (``grid/`` with ``grid_id`` / ``point`` / the coordinates,
``values/`` with the fields and their values) is read with the grids from ``grid/`` and no coordinate column scanned
from ``values/``. Everything is compared with the long layout and with ``TableReader(GribReader(f).to_table())``.
"""

import random
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

import gribtoarrow
from gribtoarrow import GribReader, TableReader, open_table
from gribtoarrow import _table as table_module

HERE = Path(__file__).resolve().parent
MULTI = HERE / "multi_version_multi_grids.grib"
AIFS = HERE / "ecmwfaifs6h.grib"
MISSING = HERE / "missing_values.grib"

OPTIONS = [
    pytest.param({}, id="default"),
    pytest.param({"nearest": "valid"}, id="valid"),
    pytest.param({"neighbours": 4, "interpolate": "idw"}, id="idw"),
    pytest.param({"max_distance": 20.0}, id="max_distance"),
]


def canon(table: pa.Table) -> pa.Table:
    """Dictionary columns as their values, rows sorted (the files of a directory are listed in any order)."""
    for i, field in enumerate(table.schema):
        if pa.types.is_dictionary(field.type):
            table = table.set_column(i, field.name, table.column(i).cast(field.type.value_type))
    return table.sort_by([(name, "ascending") for name in table.column_names])


def box(lon0, lat0, lon1, lat1):
    return {"type": "Polygon", "coordinates": [[[lon0, lat0], [lon1, lat0], [lon1, lat1], [lon0, lat1], [lon0, lat0]]]}


def stations(table: pa.Table, n=150, seed=5):
    rng = random.Random(seed)
    lat, lon = table["Latitudes"].to_pylist(), table["Longitudes"].to_pylist()
    return pa.table(
        {
            "name": [f"p{i}" for i in range(n)],
            "lat": [rng.uniform(min(lat), max(lat)) for _ in range(n)],
            "lon": [rng.uniform(min(lon), max(lon)) for _ in range(n)],
        }
    )


def shapes_for(table: pa.Table):
    lat, lon = table["Latitudes"].to_pylist(), table["Longitudes"].to_pylist()
    lat0, lat1, lon0, lon1 = min(lat), max(lat), min(lon), max(lon)
    w, h = lon1 - lon0, lat1 - lat0
    return {
        "a": box(lon0 + 0.2 * w, lat0 + 0.2 * h, lon0 + 0.6 * w, lat0 + 0.7 * h),
        "b": box(lon0 + 0.5 * w, lat0 + 0.4 * h, lon0 + 0.9 * w, lat0 + 0.8 * h),
    }


@pytest.fixture(scope="module", params=[MULTI, AIFS, MISSING], ids=lambda p: p.stem)
def exports(request, tmp_path_factory):
    source = request.param
    root = tmp_path_factory.mktemp(source.stem)
    GribReader(str(source)).to_parquet(str(root / "normalized"), layout="normalized")
    GribReader(str(source)).to_parquet(str(root / "long"))
    long_table = GribReader(str(source)).to_table()
    return {"normalized": root / "normalized", "long": root / "long", "table": long_table}


def no_run(table: pa.Table) -> pa.Table:
    """``table`` without ``forecast_date`` / ``modelNo``: an export has them from its metadata (the run and member of
    GRIB), the in-memory table has the valid time and null (see tests/test_table_metadata.py)."""
    return table.drop_columns([n for n in ("forecast_date", "modelNo") if n in table.column_names])


def readers(exports):
    # radius=: an export records the earth radius of each message (GRIB's), the table of ``to_table()`` has none and uses
    # 6371.229; multi_version_multi_grids has the same coordinates on two earth shapes, which the layouts record
    # differently (see tests/test_table_metadata.py), and these tests are about the paths, not the radius
    return (
        open_table(exports["normalized"], radius=6371.229),
        open_table(exports["long"], radius=6371.229),
        TableReader(exports["table"]),
    )


# ---- parity ------------------------------------------------------------------------------------------------------------


def test_a_normalized_export_is_read_as_the_fast_path(exports):
    normalized = open_table(exports["normalized"])
    assert isinstance(normalized, TableReader)
    assert len(normalized) == len(TableReader(exports["table"]))
    assert "grid_id" in normalized.columns_read
    assert normalized._catalogue is not None
    assert open_table(exports["long"])._catalogue is None


def test_same_fields_and_to_table(exports):
    n, lg, t = readers(exports)

    def keys(reader):
        return sorted((f.variable, f.level, f.level_type, f.step, f.valid_time) for f in reader)

    assert keys(n) == keys(t) == keys(lg)
    a, b, c = (canon(r.to_table()) for r in (n, lg, t))
    assert a.schema.equals(c.schema)
    assert a.equals(b)
    assert a.equals(c)


@pytest.mark.parametrize("options", OPTIONS)
def test_locations_parity(exports, options):
    points = stations(exports["table"])
    raw = [r.with_locations(points, **options).to_table() for r in readers(exports)]
    assert canon(raw[0]).equals(canon(raw[1]))  # the layouts agree, run and member included
    a, b, c = (canon(no_run(t)) for t in raw)
    assert a.equals(b)
    if "interpolate" in options:  # the weighted sum follows the order of equal distances: an ulp
        assert a.schema.equals(c.schema)
        assert a.num_rows == c.num_rows
        diff = pc.max(pc.abs(pc.subtract(a["value"], c["value"]))).as_py()
        assert diff is None or diff <= 1e-9
        assert a["value"].null_count == c["value"].null_count
    else:
        assert a.equals(c)


def test_local_time_parity(exports):
    pytest.importorskip("tzfpy")
    points = stations(exports["table"], n=20)
    a, c = (
        canon(no_run(r.with_locations(points, local_time=True).to_table()))
        for r in (readers(exports)[0], readers(exports)[2])
    )
    assert a.equals(c)


@pytest.mark.parametrize("cells", ["centre", "touched", "fraction"])
def test_shapes_parity(exports, cells):
    spec = shapes_for(exports["table"])
    n, lg, t = readers(exports)
    try:
        expected = canon(no_run(t.with_shapes(spec, cells=cells).to_table()))
    except ValueError:
        # not a regular grid: touched / fraction are not available, and not on the normalized one either
        with pytest.raises(ValueError):
            n.with_shapes(spec, cells=cells).to_table()
        return
    a = canon(no_run(n.with_shapes(spec, cells=cells).to_table()))
    b = canon(no_run(lg.with_shapes(spec, cells=cells).to_table()))
    assert a.equals(b)
    assert a.equals(expected)


def test_where_keep_check_and_stream(exports):
    n, _, t = readers(exports)
    name = next(iter(n)).variable
    a = canon(open_table(exports["normalized"]).where(variable=name).to_table())
    c = canon(TableReader(exports["table"]).where(variable=name).to_table())
    assert a.equals(c)
    assert n.check().ok
    assert [r.found for r in n.check().rows if r.role == "latitude"] == ["Latitudes"]
    fields = list(open_table(exports["normalized"]))
    assert fields[0].get_data().schema.equals(list(TableReader(exports["table"]))[0].get_data().schema)
    mapped = open_table(exports["normalized"]).map(lambda f: f.get_data().num_rows)
    assert sorted(mapped) == sorted(f.get_data().num_rows for f in TableReader(exports["table"]))


def test_names_v1_and_longitudes_both(tmp_path):
    GribReader(str(AIFS)).to_parquet(str(tmp_path / "n"), layout="normalized", names="v1", longitudes="both")
    expected = GribReader(str(AIFS)).to_table(names="v1", longitudes="both")
    result = open_table(tmp_path / "n", names="v1", longitudes="both").to_table()
    assert canon(result).equals(canon(expected))
    file = open_table(tmp_path / "n", names="v1", longitudes="file").to_table()
    assert canon(file).equals(canon(GribReader(str(AIFS)).to_table(names="v1", longitudes="file")))


# ---- the grids come from grid/, the values scan skips the coordinates ---------------------------------------------------


@pytest.fixture
def scans(monkeypatch):
    seen = []
    scan = table_module._scan

    def recording(dataset, columns):
        seen.append((sorted(dataset.schema.names), list(columns)))
        return scan(dataset, columns)

    monkeypatch.setattr(table_module, "_scan", recording)
    return seen


def test_the_grids_are_read_from_grid_and_values_have_no_coordinates(tmp_path, scans):
    GribReader(str(MULTI)).to_parquet(str(tmp_path / "n"), layout="normalized", geometry="wkb")
    reader = open_table(tmp_path / "n")
    first = next(iter(open_table(tmp_path / "n")))
    points = stations(GribReader(str(MULTI)).to_table(), 5)
    scans.clear()
    result = reader.where(variable=first.variable).with_locations(points).to_table()
    assert result.num_rows
    grid_scans = [cols for schema, cols in scans if "geometry" in schema]
    value_scans = [cols for schema, cols in scans if "geometry" not in schema]
    assert len(grid_scans) == 1 and len(value_scans) == 1
    # grid/: the keys and the coordinates, not the geometry written next to them
    assert set(grid_scans[0]) == {"grid_id", "point", "Latitudes", "Longitudes"}
    # values/: the identity, the value and the keys; no coordinate (they are not even in the files)
    assert not {"Latitudes", "Longitudes"} & set(value_scans[0])
    assert {"grid_id", "point", "Values"} <= set(value_scans[0])
    assert reader.columns_read is not None and "Latitudes" not in reader.columns_read
    # one catalogue entry per grid of the file, and one location build per grid used
    assert len(reader._catalogue.bounds) == 4  # one per set of coordinates and earth radius
    assert reader.location_cache_info()["grids"] == reader.location_cache_info()["builds"] >= 1


def test_the_grid_catalogue_is_read_once(tmp_path, scans):
    GribReader(str(MULTI)).to_parquet(str(tmp_path / "n"), layout="normalized")
    reader = open_table(tmp_path / "n")
    reader.to_table()
    list(reader)
    reader.where(variable=next(iter(reader)).variable).with_locations(
        pa.table({"name": ["a"], "lat": [50.0], "lon": [-100.0]})
    ).to_table()
    assert len([1 for schema, _ in scans if "Latitudes" in schema and "Values" not in schema]) == 1


def test_a_grid_is_one_object_for_its_fields(tmp_path):
    GribReader(str(MULTI)).to_parquet(str(tmp_path / "n"), layout="normalized")
    reader = open_table(tmp_path / "n")
    ids = {f.grid_id for f in reader}
    assert len(ids) == 4
    assert len(reader._all_grids()) == 4


# ---- points the values do not have ---------------------------------------------------------------------------------------


def build_export(tmp_path, rows):
    """A tiny normalized export: one 3 x 2 regular grid; ``rows`` = {field: {point: value}}."""
    grid = pa.table(
        {
            "grid_id": pa.array([7] * 6, pa.int64()),
            "point": pa.array(range(6), pa.uint32()),
            "Latitudes": [10.0, 10.0, 11.0, 11.0, 12.0, 12.0],
            "Longitudes": [0.0, 1.0, 0.0, 1.0, 0.0, 1.0],
        }
    )
    (tmp_path / "grid").mkdir()
    (tmp_path / "values").mkdir()
    pq.write_table(grid, tmp_path / "grid" / "g.parquet")
    names, points, values = [], [], []
    for name, mapping in rows.items():
        for point, value in mapping.items():
            names.append(name)
            points.append(point)
            values.append(value)
    table = pa.table(
        {
            "shortName": names,
            "step": pa.array([0] * len(names), pa.int64()),
            "grid_id": pa.array([7] * len(names), pa.int64()),
            "point": pa.array(points, pa.uint32()),
            "Values": pa.array(values, pa.float64()),
        }
    )
    pq.write_table(table, tmp_path / "values" / "v.parquet")
    return tmp_path


def test_absent_points_are_null_and_unordered_rows_are_put_in_order(tmp_path):
    root = build_export(
        tmp_path,
        {
            "full": {0: 1.0, 1: 2.0, 2: 3.0, 3: 4.0, 4: 5.0, 5: 6.0},
            "short": {5: 60.0, 1: 20.0, 3: 40.0},  # points 0, 2, 4 absent, rows out of order
        },
    )
    reader = open_table(root)
    result = reader.to_table()
    by_name = {n: result.filter(pc.equal(result["shortName"], n)) for n in ("full", "short")}
    assert by_name["full"]["Values"].to_pylist() == [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]
    assert by_name["short"]["Values"].to_pylist() == [None, 20.0, None, 40.0, None, 60.0]
    assert by_name["short"]["Latitudes"].to_pylist() == [10.0, 10.0, 11.0, 11.0, 12.0, 12.0]
    # nearest="valid" skips the absent points
    located = open_table(root).where(variable="short").with_locations(
        pa.table({"name": ["a"], "lat": [10.0], "lon": [0.4]}), nearest="valid"
    ).to_table()
    assert located["value"].to_pylist() == [20.0]
    assert located["nearestlongitude"].to_pylist() == [1.0]
    # the regular grid is recovered from grid/ (touched needs it)
    spec = {"a": box(-0.5, 9.5, 1.5, 11.5)}
    assert open_table(root).with_shapes(spec, cells="touched").to_table().num_rows


def test_a_point_beyond_its_grid_and_an_unknown_grid_raise(tmp_path):
    root = tmp_path / "a"
    root.mkdir()
    build_export(root, {"x": {0: 1.0, 9: 2.0}})
    with pytest.raises(ValueError, match="beyond"):
        open_table(root).to_table()
    values = pq.read_table(root / "values")
    pq.write_table(values.set_column(2, "grid_id", pa.array([8, 8], pa.int64())), root / "values" / "v.parquet")
    with pytest.raises(ValueError, match="does not have"):
        open_table(root).to_table()


def test_variables_is_rejected_for_a_normalized_export(tmp_path):
    GribReader(str(AIFS)).to_parquet(str(tmp_path / "n"), layout="normalized")
    with pytest.raises(ValueError, match="variables="):
        open_table(tmp_path / "n", variables={"Values": "2t"})


# ---- open_table on every source, gribtoarrow.open ---------------------------------------------------------------------------


def test_open_table_sources(tmp_path):
    table = GribReader(str(AIFS)).to_table()
    GribReader(str(AIFS)).to_parquet(str(tmp_path / "long"))
    GribReader(str(AIFS)).to_parquet(str(tmp_path / "single.parquet"), single_file=True)
    GribReader(str(AIFS)).to_parquet(str(tmp_path / "norm"), layout="normalized")
    expected = canon(table)
    for source in (table, tmp_path / "long", str(tmp_path / "long"), tmp_path / "single.parquet", tmp_path / "norm"):
        reader = open_table(source)
        assert isinstance(reader, TableReader)
        assert canon(reader.to_table()).equals(expected)
    assert canon(open_table(table.to_reader()).to_table()).equals(expected)
    assert open_table(table, keep=None, radius=6371.0).radius == 6371.0


def test_gribtoarrow_open_dispatches_parquet(tmp_path):
    GribReader(str(AIFS)).to_parquet(str(tmp_path / "long"))
    GribReader(str(AIFS)).to_parquet(str(tmp_path / "single.parquet"), single_file=True)
    GribReader(str(AIFS)).to_parquet(str(tmp_path / "norm"), layout="normalized")
    for path in ("long", "single.parquet", "norm"):
        reader = gribtoarrow.open(tmp_path / path)
        assert isinstance(reader, TableReader)
        assert len(reader) == sum(1 for _ in GribReader(str(AIFS)))
    assert isinstance(gribtoarrow.open(tmp_path / "norm", format="table", radius=6000.0), TableReader)
    renamed = tmp_path / "data.bin"
    (tmp_path / "single.parquet").rename(renamed)
    assert isinstance(gribtoarrow.open(renamed, format="table"), TableReader)
    with pytest.raises(ValueError, match="Cannot tell"):
        gribtoarrow.open(renamed)
    with pytest.raises(ValueError, match="table"):
        gribtoarrow.open(b"GRIB", format="table")
    with pytest.raises(ValueError, match="URL"):
        gribtoarrow.open("https://example.com/x.parquet", format="table")
    # what GRIB does is unchanged
    assert isinstance(gribtoarrow.open(AIFS), GribReader)
