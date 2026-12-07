"""Parsing, labels, errors, CRS and the reference point-in-polygon test of gribtoarrow.shapes (S2).

The C++ comparisons (S3, at the end) check `contains` / `contains_regular` against it bit for bit. The reader
integration and Zarr partial-read tests of docs/plans/shapes.md section 5 belong to S4 and S5.
"""

import json
import sys
import time
import zipfile
from pathlib import Path

import pyarrow as pa
import pytest

from gribtoarrow import shapes
from gribtoarrow.shapes import _reference_contains

DATA = Path(__file__).resolve().parent / "data" / "shapes"
BASIC = DATA / "basic.geojson"


def _doc(name: str = "basic.geojson") -> dict:
    return json.loads((DATA / name).read_text())


def _geometries() -> list[dict]:
    return [f["geometry"] for f in _doc()["features"]]


def _same(a: shapes.ShapeSet, b: shapes.ShapeSet) -> None:
    assert a.labels == b.labels
    for name in ("x", "y", "ring_offsets", "part_offsets", "shape_offsets"):
        assert getattr(a, name).equals(getattr(b, name)), name
    assert a.bbox.equals(b.bbox)


def _grid(step: float = 5.0) -> tuple[list[float], list[float]]:
    lats, lons = [], []
    lat = -90.0
    while lat <= 90.0:
        lon = -180.0
        while lon < 180.0:
            lats.append(lat)
            lons.append(lon)
            lon += step
        lat += step
    return lats, lons


def _members(shape_set: shapes.ShapeSet, lats=None, lons=None) -> dict[int, list[int]]:
    if lats is None or lons is None:
        lats, lons = _grid()
    table = _reference_contains(shape_set, lats, lons)
    out: dict[int, list[int]] = {}
    for sid, index in zip(
        table["shape_id"].to_pylist(), table["point_index"].to_pylist(), strict=True
    ):
        out.setdefault(sid, []).append(index)
    return out


def _square(x0: float, y0: float, x1: float, y1: float) -> dict:
    return {
        "type": "Polygon",
        "coordinates": [[[x0, y0], [x1, y0], [x1, y1], [x0, y1], [x0, y0]]],
    }


@pytest.fixture()
def reference() -> shapes.ShapeSet:
    return shapes.read(BASIC)


# ---------------------------------------------------------------------------------------------------- parsing


def test_layout_of_basic(reference):
    assert len(reference) == 4
    assert reference.x.type == pa.float64() and reference.y.type == pa.float64()
    assert reference.ring_offsets.type == pa.int64()
    assert reference.ring_offsets.to_pylist() == [
        0,
        4,
        8,
        12,
        16,
        20,
        24,
    ]  # no closing duplicates
    assert reference.part_offsets.to_pylist() == [
        0,
        1,
        2,
        4,
        5,
        6,
    ]  # H has 2 rings, M has 2 parts
    assert reference.shape_offsets.to_pylist() == [0, 1, 2, 3, 5]
    assert reference.bbox.to_pylist()[0] == {
        "minx": -10.0,
        "miny": 40.0,
        "maxx": 10.0,
        "maxy": 50.0,
    }
    assert reference.properties.num_columns == 0


@pytest.mark.parametrize(
    "build",
    [
        lambda: str(BASIC),
        lambda: BASIC,
        lambda: BASIC.read_text(),
        lambda: "  \n" + BASIC.read_text(),
        lambda: _doc(),
        lambda: _doc()["features"],
        lambda: [_doc()],
        lambda: (
            [{"type": "FeatureCollection", "features": _doc()["features"][:2]}]
            + _doc()["features"][2:]
        ),
        lambda: _geometries(),
        lambda: tuple(_geometries()),
        lambda: [json.dumps(g) for g in _geometries()],
        lambda: {
            "0": _geometries()[0],
            "1": _geometries()[1],
            "2": _geometries()[2],
            "3": _geometries()[3],
        },
    ],
    ids=[
        "path-str",
        "path",
        "text",
        "text-whitespace",
        "dict",
        "features",
        "wrapped-collection",
        "collections-and-features",
        "geometries",
        "tuple",
        "geometry-texts",
        "mapping",
    ],
)
def test_input_forms_match_basic(build, reference):
    _same(shapes.read(build()), reference)


def test_feature_input():
    feature = _doc()["features"][0]
    assert len(shapes.read(feature)) == 1
    assert len(shapes.read(feature["geometry"])) == 1


def test_geo_interface_object(reference):
    class Wrapper:
        def __init__(self, document):
            self.__geo_interface__ = document

    _same(shapes.read(Wrapper(_doc())), reference)
    _same(shapes.read([Wrapper(g) for g in _geometries()]), reference)


def test_geo_interface_shapely(reference):
    shapely_geometry = pytest.importorskip("shapely.geometry")
    objects = [shapely_geometry.shape(g) for g in _geometries()]
    assert _members(shapes.read(objects)) == _members(reference)


def test_wkt_and_wkb(reference):
    shapely = pytest.importorskip("shapely")
    geometries = [shapely.geometry.shape(g) for g in _geometries()]
    assert _members(shapes.read([g.wkt for g in geometries])) == _members(reference)
    assert _members(shapes.read([g.wkb for g in geometries])) == _members(reference)
    assert _members(shapes.read(geometries[0].wkt.lower())) == {
        0: _members(reference)[0]
    }
    assert len(shapes.read(bytearray(geometries[3].wkb))) == 1


@pytest.mark.parametrize("name", ["basic.shp", "basic.zip", "basic.zip/basic.shp"])
def test_shapefile_and_zip(name, reference):
    pytest.importorskip("shapefile")
    from_shapefile = shapes.read(str(DATA / name), properties=True)
    assert from_shapefile.labels == reference.labels
    assert from_shapefile.part_offsets.equals(reference.part_offsets)
    assert from_shapefile.shape_offsets.equals(reference.shape_offsets)
    assert from_shapefile.bbox.equals(reference.bbox)
    assert _members(from_shapefile) == _members(reference)
    assert from_shapefile.properties.to_pylist()[2] == {"name": "H", "code": 3}


def test_shapefile_path_object():
    pytest.importorskip("shapefile")
    assert len(shapes.read(DATA / "basic.shp")) == 4


def test_zip_with_several_shapefiles(tmp_path):
    pytest.importorskip("shapefile")
    archive = tmp_path / "two.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        for stem in ("one", "two"):
            for suffix in (".shp", ".shx", ".dbf", ".prj"):
                zf.write(DATA / f"basic{suffix}", f"{stem}{suffix}")
    with pytest.raises(ValueError, match=r"several shapefiles \(one\.shp, two\.shp\)"):
        shapes.read(archive)
    assert len(shapes.read(f"{archive}/two.shp")) == 4


def test_lists_mix_forms(reference):
    parts = [DATA / "basic.geojson", _doc()["features"][0]]
    assert len(shapes.read(parts)) == 5


# ---------------------------------------------------------------------------------------------------- labels


def test_default_labels_are_positions(reference):
    assert reference.labels == ["0", "1", "2", "3"]


def test_default_labels_use_feature_ids_only_when_all_have_one():
    document = _doc()
    for i, feature in enumerate(document["features"]):
        feature["id"] = f"id{i}"
    assert shapes.read(document).labels == ["id0", "id1", "id2", "id3"]
    del document["features"][2]["id"]
    assert shapes.read(document).labels == ["0", "1", "2", "3"]
    for feature in document["features"]:
        feature["id"] = 7
    assert shapes.read(document).labels == ["7"] * 4  # labels need not be unique


def test_label_property():
    assert shapes.read(BASIC, label="name").labels == ["A", "B", "H", "M"]
    assert shapes.read(BASIC, label="code").labels == ["1", "2", "3", "4"]


def test_label_property_missing_or_null():
    with pytest.raises(KeyError, match="Shape 0 has no property 'nope'"):
        shapes.read(BASIC, label="nope")
    document = _doc()
    document["features"][1]["properties"]["name"] = None
    with pytest.raises(KeyError, match="Shape 1 has no property 'name'"):
        shapes.read(document, label="name")


def test_label_sequence():
    assert shapes.read(BASIC, label=["w", "x", "y", "z"]).labels == ["w", "x", "y", "z"]
    with pytest.raises(ValueError, match="^label has 2 names for 4 shapes$"):
        shapes.read(BASIC, label=["a", "b"])


def test_mapping_keys_are_labels():
    named = shapes.read(
        {"north": _square(0, 10, 10, 20), "south": _square(0, -20, 10, -10)}
    )
    assert named.labels == ["north", "south"]
    with pytest.raises(
        ValueError, match=r"^label can not be given with a \{label: shape\} mapping$"
    ):
        shapes.read({"a": _square(0, 0, 1, 1)}, label="name")
    with pytest.raises(ValueError, match="exactly one shape"):
        shapes.read({"a": [_square(0, 0, 1, 1), _square(2, 2, 3, 3)]})


def test_properties_inference():
    table = shapes.read(BASIC, properties=True).properties
    assert table.column_names == ["name", "code"]
    assert table["name"].to_pylist() == ["A", "B", "H", "M"]
    assert table["code"].type == pa.int64()


def test_properties_subset_and_missing_keys_are_null():
    document = _doc()
    document["features"][0]["properties"]["extra"] = 1.5
    table = shapes.read(document, properties=["extra", "code"]).properties
    assert table.column_names == ["extra", "code"]
    assert table["extra"].to_pylist() == [1.5, None, None, None]
    assert (
        shapes.read(document, properties=["absent"]).properties["absent"].null_count
        == 4
    )


def test_properties_true_keeps_first_seen_order():
    document = _doc()
    document["features"][0]["properties"] = {"b": 1}
    document["features"][1]["properties"] = {"a": 2, "b": 3}
    assert shapes.read(document, properties=True).properties.column_names == [
        "b",
        "a",
        "name",
        "code",
    ]


def test_properties_mixed_types_fall_back_to_strings():
    document = _doc()
    for feature, value in zip(document["features"], [1, "two", None, 4.5], strict=True):
        feature["properties"] = {"v": value}
    column = shapes.read(document, properties=True).properties["v"]
    assert column.type == pa.string()
    assert column.to_pylist() == ["1", "two", None, "4.5"]


@pytest.mark.parametrize(
    "name",
    ["shape_id", "shape", "latitude", "value", "datetime", "modelNo", "message_id"],
)
def test_property_clashing_with_an_output_column(name):
    document = _doc()
    document["features"][0]["properties"][name] = 1
    with pytest.raises(
        ValueError, match=f"^Property '{name}' clashes with an output column$"
    ):
        shapes.read(document, properties=True)
    with pytest.raises(ValueError, match="clashes"):
        shapes.read(document, properties=[name])


# ---------------------------------------------------------------------------------------------------- errors


def test_error_not_a_polygon():
    point = {
        "type": "Feature",
        "properties": {},
        "geometry": {"type": "Point", "coordinates": [1, 2]},
    }
    with pytest.raises(
        ValueError,
        match="^Shape 1 is a Point: only Polygon and MultiPolygon shapes are supported$",
    ):
        shapes.read([_square(0, 0, 1, 1), point])
    with pytest.raises(ValueError, match="^Shape 0 is a LineString: only Polygon"):
        shapes.read({"type": "LineString", "coordinates": [[0, 0], [1, 1]]})
    with pytest.raises(ValueError, match="^Shape 0 is a GeometryCollection: only"):
        shapes.read({"type": "GeometryCollection", "geometries": []})
    with pytest.raises(ValueError, match="^Shape 0 is a None: only"):
        shapes.read({"type": "Feature", "properties": {}, "geometry": None})


def test_error_short_ring():
    ring = {"type": "Polygon", "coordinates": [[[0, 0], [1, 0], [0, 0]]]}
    with pytest.raises(
        ValueError, match="^Shape 1 has a ring with fewer than 4 positions$"
    ):
        shapes.read([_square(0, 0, 1, 1), ring])
    with pytest.raises(ValueError, match="fewer than 4"):
        shapes.read({"type": "Polygon", "coordinates": [[[0, 0], [1, 0]]]})


def test_unclosed_rings_are_closed_silently():
    closed = shapes.read(_square(0, 0, 10, 10))
    unclosed = shapes.read(
        {"type": "Polygon", "coordinates": [[[0, 0], [10, 0], [10, 10], [0, 10]]]}
    )
    _same(closed, unclosed)


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf")])
def test_error_non_finite(bad):
    polygon = {"type": "Polygon", "coordinates": [[[0, 0], [1, 0], [1, bad], [0, 0]]]}
    with pytest.raises(ValueError, match="^Shape 1 has a non finite coordinate$"):
        shapes.read([_square(0, 0, 1, 1), polygon])
    with pytest.raises(ValueError, match="non finite"):
        shapes.read(
            json.dumps(polygon)
        )  # json.dumps writes NaN / Infinity, which json.loads accepts


def test_error_no_shapes():
    for empty in ([], {"type": "FeatureCollection", "features": []}, {}):
        with pytest.raises(ValueError, match="^No shapes given$"):
            shapes.read(empty)


def test_error_empty_polygon():
    with pytest.raises(ValueError, match="^Shape 0 is empty$"):
        shapes.read({"type": "Polygon", "coordinates": []})


def test_error_unknown_suffix(tmp_path):
    path = tmp_path / "shapes.csv"
    path.write_text("x")
    with pytest.raises(
        ValueError,
        match=r"^Unknown shapes file type '\.csv': use \.geojson, \.json, \.shp or \.zip$",
    ):
        shapes.read(path)
    with pytest.raises(ValueError, match="Unknown shapes file type '.csv'"):
        shapes.read(str(path))


def test_error_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError, match="nowhere.geojson"):
        shapes.read(str(tmp_path / "nowhere.geojson"))
    with pytest.raises(FileNotFoundError):
        shapes.read(tmp_path / "nowhere.geojson")
    with pytest.raises(FileNotFoundError):
        shapes.read("some words")


def test_error_unreadable_type():
    with pytest.raises(TypeError):
        shapes.read(42)


def test_error_pole_ring_on_the_equator():
    ring = [[0, 0], [90, 0], [180, 0], [-90, 0], [0, 0]]
    with pytest.raises(
        ValueError, match="^Shape 0 has a ring around a pole on the equator$"
    ):
        shapes.read({"type": "Polygon", "coordinates": [ring]})


def test_error_missing_pyshp(monkeypatch):
    monkeypatch.setitem(sys.modules, "shapefile", None)
    message = r"^Reading shapefiles needs pyshp: pip install 'gribtoarrow\[shapes\]'$"
    for name in ("basic.shp", "basic.zip"):
        with pytest.raises(ImportError, match=message):
            shapes.read(DATA / name)


def test_error_missing_shapely(monkeypatch):
    monkeypatch.setitem(sys.modules, "shapely", None)
    message = r"^WKT / WKB shapes need shapely: pip install shapely$"
    with pytest.raises(ImportError, match=message):
        shapes.read("POLYGON ((0 0, 1 0, 1 1, 0 0))")
    with pytest.raises(ImportError, match=message):
        shapes.read(b"\x01\x03\x00\x00\x00")


# ---------------------------------------------------------------------------------------------------- CRS

_PROJECTED_ERROR = (
    r"^The shapes in '.*projected\.zip' are in a projected coordinate system \(WGS_1984_Web_Mercator_Auxiliary_Sphere\): "
    r"install pyproj \(pip install pyproj\) to reproject them, or reproject them to WGS84 \(EPSG:4326\) first$"
)


def test_projected_prj_without_pyproj_raises(monkeypatch):
    pytest.importorskip("shapefile")
    monkeypatch.setitem(sys.modules, "pyproj", None)
    with pytest.raises(ValueError, match=_PROJECTED_ERROR):
        shapes.read(DATA / "projected.zip")


def test_projected_prj_reprojects_with_pyproj(reference):
    pytest.importorskip("shapefile")
    pytest.importorskip("pyproj")
    projected = shapes.read(DATA / "projected.zip")
    assert projected.shape_offsets.equals(reference.shape_offsets)
    for name in (
        "x",
        "y",
    ):  # shapefile rings are wound the other way: compare the sorted vertices
        got, want = (
            sorted(getattr(projected, name).to_pylist()),
            sorted(getattr(reference, name).to_pylist()),
        )
        assert max(abs(p - q) for p, q in zip(got, want, strict=True)) < 1e-6
    for column in ("minx", "miny", "maxx", "maxy"):
        got, want = (
            projected.bbox[column].to_pylist(),
            reference.bbox[column].to_pylist(),
        )
        assert max(abs(p - q) for p, q in zip(got, want, strict=True)) < 1e-6
    # the fixture's metres are rounded to 1 mm, so test points that are not on an edge
    lats, lons = _grid()
    lats, lons = [v + 0.37 for v in lats], [v + 0.37 for v in lons]
    assert _members(projected, lats, lons) == _members(reference, lats, lons)


def test_geographic_prj_is_accepted():
    pytest.importorskip("shapefile")
    assert "GEOGCS" in (DATA / "basic.prj").read_text()
    assert len(shapes.read(DATA / "basic.shp")) == 4


def _with_crs(name: str) -> dict:
    document = _doc()
    document["crs"] = {"type": "name", "properties": {"name": name}}
    return document


@pytest.mark.parametrize(
    "name",
    [
        "urn:ogc:def:crs:OGC:1.3:CRS84",
        "EPSG:4326",
        "urn:ogc:def:crs:EPSG::4326",
        "urn:ogc:def:crs:OGC::CRS84",
    ],
)
def test_geojson_wgs84_crs_member_is_accepted(name, reference):
    _same(shapes.read(_with_crs(name)), reference)


def test_geojson_other_crs_without_pyproj_raises(monkeypatch):
    monkeypatch.setitem(sys.modules, "pyproj", None)
    with pytest.raises(
        ValueError,
        match=r"^The shapes in 'shapes' are in a projected coordinate system \(EPSG:3857\)",
    ):
        shapes.read(_with_crs("EPSG:3857"))


def test_geojson_other_crs_reprojects_with_pyproj(reference):
    pyproj = pytest.importorskip("pyproj")
    transformer = pyproj.Transformer.from_crs(4326, 3857, always_xy=True)
    document = _doc()
    for feature in document["features"]:
        geometry = feature["geometry"]
        polygons = (
            [geometry["coordinates"]]
            if geometry["type"] == "Polygon"
            else geometry["coordinates"]
        )
        for polygon in polygons:
            for ring in polygon:
                ring[:] = [list(transformer.transform(x, y)) for x, y in ring]
    document["crs"] = {"type": "name", "properties": {"name": "EPSG:3857"}}
    got = shapes.read(document)
    assert (
        max(
            abs(p - q)
            for p, q in zip(got.x.to_pylist(), reference.x.to_pylist(), strict=True)
        )
        < 1e-6
    )
    assert (
        max(
            abs(p - q)
            for p, q in zip(got.y.to_pylist(), reference.y.to_pylist(), strict=True)
        )
        < 1e-6
    )


def test_geodataframe_like_object_with_projected_crs_is_converted(reference):
    class Crs:
        is_projected = True

    class Frame:
        crs = Crs()
        converted_to = None

        def __init__(self, document):
            self.__geo_interface__ = document

        def to_crs(self, epsg):
            Frame.converted_to = epsg
            return Frame(_doc())

    _same(shapes.read(Frame({"type": "FeatureCollection", "features": []})), reference)
    assert Frame.converted_to == 4326


# ---------------------------------------------------------------------------------------------------- geometry


def test_holes_overlap_and_multipolygon_union(reference):
    # grid points at 5 degrees: (lat, lon) -> index
    lats, lons = _grid()
    members = _members(reference, lats, lons)

    def has(shape: int, lat: float, lon: float) -> bool:
        return any(lats[i] == lat and lons[i] == lon for i in members.get(shape, []))

    assert has(0, 45, 0) and has(1, 45, 0)  # A and B overlap: one row for each
    assert has(0, 40, -10) and not has(1, 40, -10)
    assert (
        has(2, 10, 60 + 5) is False
    )  # on the left edge of the hole: x == 65 is outside (px < x is strict)
    assert not has(2, 10, 70)  # inside the hole
    assert has(2, 0, 70)  # inside H, below the hole
    assert has(3, -10, -50) and has(3, -25, -25)  # both parts of M: the union
    assert not has(3, -10, -25)


def test_holes_are_even_odd_regardless_of_winding():
    # same hole with the hole wound the same way as the exterior
    ext = [[0, 0], [10, 0], [10, 10], [0, 10], [0, 0]]
    hole = [[2, 2], [8, 2], [8, 8], [2, 8], [2, 2]]
    for hole_ring in (hole, hole[::-1]):
        shape = shapes.read({"type": "Polygon", "coordinates": [ext, hole_ring]})
        got = _members(shape, [5.0, 1.0], [5.0, 1.0])
        assert got == {0: [1]}


def test_unsplit_antimeridian_polygon_equals_split(tmp_path):
    unsplit = shapes.read(DATA / "antimeridian_unsplit.geojson")
    split = shapes.read(DATA / "antimeridian_split.geojson")
    assert unsplit.x.to_pylist() == [
        170.0,
        190.0,
        190.0,
        170.0,
    ]  # continuous longitudes
    assert unsplit.bbox.to_pylist()[0]["maxx"] == 190.0
    lats, lons = [], []
    for lat in range(-12, 13, 2):
        for lon in range(-180, 180, 1):
            lats.append(float(lat))
            lons.append(float(lon))
    a, b = _members(unsplit, lats, lons), _members(split, lats, lons)
    assert a == b
    chosen = {(lats[i], lons[i]) for i in a[0]}
    assert (
        (0.0, 175.0) in chosen and (0.0, -175.0) in chosen and (0.0, 0.0) not in chosen
    )
    # lon 360-style input for the same points is the same point
    shifted = [lon + 360.0 for lon in lons]
    assert _members(unsplit, lats, shifted) == a


def test_polar_ring_is_closed_via_the_pole():
    polar = shapes.read(DATA / "polar.geojson")
    assert polar.x.to_pylist() == [0.0, 90.0, 180.0, 270.0, 360.0, 360.0, 0.0]
    assert polar.y.to_pylist() == [80.0, 80.0, 80.0, 80.0, 80.0, 90.0, 90.0]
    lats, lons = [], []
    for lat in (90.0, 89.0, 80.5, 80.0, 79.0, 0.0):
        for lon in range(-180, 180, 15):
            lats.append(lat)
            lons.append(float(lon))
    inside = {(lats[i], lons[i]) for i in _members(polar, lats, lons).get(0, [])}
    assert {lon for lat, lon in inside if lat == 90.0} == {
        float(lon) for lon in range(-180, 180, 15)
    }
    assert {lat for lat, _ in inside} == {
        90.0,
        89.0,
        80.5,
        80.0,
    }  # the 80 N row is in, 79 N is out
    assert len(inside) == 4 * 24


def test_south_polar_ring_uses_the_south_pole():
    ring = [[0, -70], [120, -70], [-120, -70], [0, -70]]
    polygon = shapes.read({"type": "Polygon", "coordinates": [ring]})
    assert polygon.y.to_pylist()[-2:] == [-90.0, -90.0]
    assert _members(polygon, [-90.0, -80.0, -60.0], [10.0, 200.0, 10.0]) == {0: [0, 1]}


def test_antarctica_style_polygon_includes_the_pole_row():
    antarctica = shapes.read(DATA / "natural_earth_style_antarctica.geojson")
    assert antarctica.x.to_pylist() == [
        -180.0,
        -90.0,
        0.0,
        90.0,
        180.0,
        180.0,
        -180.0,
    ]  # no unwrap, no pole ring
    assert antarctica.bbox.to_pylist()[0] == {
        "minx": -180.0,
        "miny": -90.0,
        "maxx": 180.0,
        "maxy": -60.0,
    }
    lats = [-90.0, -75.0, -60.0, -59.0]
    got = _members(antarctica, lats * 3, [-180.0] * 4 + [0.0] * 4 + [100.5] * 4)
    assert sorted(got[0]) == [
        0,
        1,
        4,
        5,
        8,
        9,
    ]  # -90 and -75 rows in; -60 (top edge) and above out


def test_zero_to_360_longitudes_are_the_same_points():
    western = shapes.read(_square(-10, 40, 10, 50))
    eastern = shapes.read(_square(350, 40, 370, 50))
    lats = [45.0] * 5
    lons = [-5.0, 355.0, 5.0, 365.0, 100.0]
    assert (
        _members(western, lats, lons)
        == _members(eastern, lats, lons)
        == {0: [0, 1, 2, 3]}
    )


def test_shared_edge_belongs_to_exactly_one_shape():
    side_by_side = shapes.read(
        {"left": _square(0, 0, 10, 10), "right": _square(10, 0, 20, 10)}
    )
    stacked = shapes.read(
        {"low": _square(0, 0, 10, 10), "high": _square(0, 10, 10, 20)}
    )
    for pair, edge_points in (
        (side_by_side, [(float(lat), 10.0) for lat in range(0, 11)]),
        (stacked, [(10.0, float(lon)) for lon in range(0, 11)]),
    ):
        la, lo = zip(*edge_points, strict=True)
        table = _reference_contains(pair, list(la), list(lo))
        counts = [
            table["point_index"].to_pylist().count(i) for i in range(len(edge_points))
        ]
        # corner points are on the outer boundary of the tiling and may be outside both
        assert max(counts) == 1
        assert counts[1:-1] == [1] * (len(edge_points) - 2)


def test_output_is_sorted_by_shape_then_point(reference):
    table = _reference_contains(reference, *_grid())
    assert table.schema.types == [pa.uint32(), pa.int64()]
    assert table.column_names == ["shape_id", "point_index"]
    pairs = list(
        zip(
            table["shape_id"].to_pylist(), table["point_index"].to_pylist(), strict=True
        )
    )
    assert pairs == sorted(pairs)
    assert {s for s, _ in pairs} == {0, 1, 2, 3}


def test_reference_contains_accepts_arrow_and_numpy_input(reference):
    np = pytest.importorskip("numpy")
    lats, lons = _grid()
    expected = _reference_contains(reference, lats, lons)
    assert _reference_contains(reference, np.array(lats), np.array(lons)).equals(
        expected
    )
    assert _reference_contains(reference, pa.array(lats), pa.array(lons)).equals(
        expected
    )
    with pytest.raises(ValueError, match="same length"):
        _reference_contains(reference, [1.0], [1.0, 2.0])


def test_representative_points(reference):
    lats, lons = shapes.representative_points(reference)
    assert lats == [45.0, 50.0, 10.0, -10.0]
    assert lons == [0.0, 10.0, 70.0, -50.0]  # M: the larger square of its two parts
    wrapped = shapes.read(_square(350, 40, 370, 50))
    assert shapes.representative_points(wrapped)[1] == [0.0]


# ---------------------------------------------------------------------------------------------- shapely


def _random_points(n: int, seed: int):
    np = pytest.importorskip("numpy")
    rng = np.random.default_rng(seed)
    lats = rng.uniform(-90, 90, n)
    lons = rng.uniform(-180, 180, n)
    return lats, lons


def _check_against_shapely(shape_set, geometries, lats, lons, lon_shifts=(0.0,)):
    shapely = pytest.importorskip("shapely")
    np = pytest.importorskip("numpy")
    got = _members(shape_set, lats.tolist(), lons.tolist())
    for s, geometry in enumerate(geometries):
        inside = np.zeros(len(lats), dtype=bool)
        for shift in lon_shifts:
            inside |= shapely.contains_xy(geometry, lons + shift, lats)
        distance = shapely.distance(shapely.points(lons, lats), geometry.boundary)
        far = distance > 1e-9
        expected = set(np.flatnonzero(inside & far).tolist())
        chosen = set(got.get(s, []))
        assert {i for i in chosen if far[i]} == expected
        # near the boundary the half-open rule decides; it only ever picks points within 1e-9 of an edge
        assert all(not far[i] for i in chosen - expected)


def test_matches_shapely_on_random_points():
    shapely = pytest.importorskip("shapely")
    lats, lons = _random_points(20_000, 1)
    for name, shift in (
        ("basic.geojson", (0.0,)),
        ("antimeridian_split.geojson", (0.0,)),
    ):
        shape_set = shapes.read(DATA / name)
        geometries = [
            shapely.geometry.shape(f["geometry"]) for f in _doc(name)["features"]
        ]
        _check_against_shapely(shape_set, geometries, lats, lons, shift)


def test_matches_shapely_on_dense_points_near_the_shapes():
    shapely = pytest.importorskip("shapely")
    np = pytest.importorskip("numpy")
    rng = np.random.default_rng(2)
    lats = np.concatenate([rng.uniform(35, 60, 5000), rng.uniform(-5, 25, 5000)])
    lons = np.concatenate([rng.uniform(-15, 25, 5000), rng.uniform(55, 85, 5000)])
    shape_set = shapes.read(BASIC)
    geometries = [shapely.geometry.shape(f["geometry"]) for f in _doc()["features"]]
    _check_against_shapely(shape_set, geometries, lats, lons)


def test_unsplit_matches_shapely_on_its_unwrapped_polygon():
    shapely = pytest.importorskip("shapely")
    lats, lons = _random_points(20_000, 3)
    shape_set = shapes.read(DATA / "antimeridian_unsplit.geojson")
    x, y = shape_set.x.to_pylist(), shape_set.y.to_pylist()
    polygon = shapely.Polygon(list(zip(x, y, strict=True)))
    _check_against_shapely(shape_set, [polygon], lats, lons, lon_shifts=(0.0, 360.0))


def test_polar_matches_shapely_on_its_closed_ring():
    shapely = pytest.importorskip("shapely")
    lats, lons = _random_points(20_000, 4)
    shape_set = shapes.read(DATA / "polar.geojson")
    polygon = shapely.Polygon(
        list(zip(shape_set.x.to_pylist(), shape_set.y.to_pylist(), strict=True))
    )
    _check_against_shapely(shape_set, [polygon], lats, lons, lon_shifts=(0.0, 360.0))


def test_antarctica_matches_shapely_on_random_points():
    shapely = pytest.importorskip("shapely")
    lats, lons = _random_points(20_000, 5)
    shape_set = shapes.read(DATA / "natural_earth_style_antarctica.geojson")
    geometries = [
        shapely.geometry.shape(f["geometry"])
        for f in _doc("natural_earth_style_antarctica.geojson")["features"]
    ]
    _check_against_shapely(shape_set, geometries, lats, lons)


# ---------------------------------------------------------------------------------------------- C++ (S3)

FIXTURES = [
    "basic.geojson",
    "antimeridian_unsplit.geojson",
    "antimeridian_split.geojson",
    "polar.geojson",
    "natural_earth_style_antarctica.geojson",
]


def _pairs(table: pa.Table) -> list[tuple[int, int]]:
    return list(
        zip(
            table["shape_id"].to_pylist(), table["point_index"].to_pylist(), strict=True
        )
    )


def _same_table(a: pa.Table, b: pa.Table) -> None:
    assert a.schema.equals(b.schema)
    assert a.equals(b)


def _star_polygons(n: int, seed: int) -> dict:
    """`n` random star shaped (non self intersecting) polygons with 20 to 60 vertices, some with holes."""
    np = pytest.importorskip("numpy")
    rng = np.random.default_rng(seed)
    features = []
    for _ in range(n):
        cx, cy = rng.uniform(-170, 170), rng.uniform(-70, 70)
        r = rng.uniform(1, 12)
        k = int(rng.integers(20, 60))
        angles = np.sort(rng.uniform(0, 2 * np.pi, k))
        radii = r * rng.uniform(0.5, 1.0, k)
        ring = [
            [float(cx + a * np.cos(t)), float(cy + a * np.sin(t))]
            for a, t in zip(radii, angles, strict=True)
        ]
        ring.append(ring[0])
        rings = [ring]
        if rng.random() < 0.3:
            hole = [
                [cx + 0.2 * r * np.cos(t), cy + 0.2 * r * np.sin(t)]
                for t in np.linspace(0, 2 * np.pi, 9)[:-1]
            ]
            hole.append(hole[0])
            rings.append([[float(a), float(b)] for a, b in hole])
        features.append(
            {
                "type": "Feature",
                "properties": {},
                "geometry": {"type": "Polygon", "coordinates": rings},
            }
        )
    return {"type": "FeatureCollection", "features": features}


def _edge_grid() -> tuple[list[float], list[float]]:
    """Axes aligned with the integer edges and vertices of the fixtures (0.5 degrees, both poles, +-180 and 360)."""
    lat_axis = [-90.0 + 0.5 * i for i in range(361)]
    lon_axis = [-180.0 + 0.5 * j for j in range(721)] + [360.0, 540.0, -360.0]
    return lat_axis, lon_axis


def _flatten(lat_axis, lon_axis):
    lats = [la for la in lat_axis for _ in lon_axis]
    lons = [lo for _ in lat_axis for lo in lon_axis]
    return lats, lons


def _mixed_random_points(n: int, seed: int):
    np = pytest.importorskip("numpy")
    rng = np.random.default_rng(seed)
    lats = np.concatenate(
        [
            rng.uniform(-90, 90, n // 2),
            rng.uniform(30, 60, n // 4),
            rng.uniform(-12, 12, n - n // 2 - n // 4),
        ]
    )
    lons = np.concatenate(
        [
            rng.uniform(-200, 380, n // 2),
            rng.uniform(-15, 25, n // 4),
            rng.uniform(165, 195, n - n // 2 - n // 4),
        ]
    )
    # also exactly integer valued points: on vertices and edges of the fixtures
    k = n // 10
    lats[:k] = rng.integers(-90, 91, k).astype(float)
    lons[:k] = rng.integers(-180, 361, k).astype(float)
    return lats, lons


@pytest.mark.parametrize("name", FIXTURES)
def test_cpp_matches_reference_bit_for_bit(name):
    shape_set = shapes.read(DATA / name)
    lat_axis, lon_axis = _edge_grid()
    lats, lons = _flatten(lat_axis, lon_axis)
    expected = _reference_contains(shape_set, lats, lons)
    assert len(expected) > 0
    got = shapes.contains(shape_set, lats, lons)
    _same_table(got, expected)
    assert got["shape_id"].type == pa.uint32()
    assert got["point_index"].type == pa.int64()
    _same_table(shapes.contains_regular(shape_set, lat_axis, lon_axis), expected)


@pytest.mark.parametrize("name", FIXTURES)
def test_cpp_matches_reference_on_100k_random_points(name):
    shape_set = shapes.read(DATA / name)
    lats, lons = _mixed_random_points(100_000, 11)
    expected = _reference_contains(shape_set, lats, lons)
    assert len(expected) > 0
    _same_table(shapes.contains(shape_set, lats, lons), expected)


def test_cpp_matches_reference_on_star_polygons():
    shape_set = shapes.read(_star_polygons(30, 7))
    lats, lons = _mixed_random_points(20_000, 12)
    # also a grid: the regular path against the reference
    lat_axis = [-80.0 + 0.7 * i for i in range(230)]
    lon_axis = [-180.0 + 0.9 * j for j in range(400)]
    expected = _reference_contains(shape_set, lats, lons)
    assert len(expected) > 0
    _same_table(shapes.contains(shape_set, lats, lons), expected)
    glats, glons = _flatten(lat_axis, lon_axis)
    expected = _reference_contains(shape_set, glats, glons)
    assert len(expected) > 0
    _same_table(shapes.contains_regular(shape_set, lat_axis, lon_axis), expected)


@pytest.mark.parametrize("name", FIXTURES)
def test_regular_path_equals_banded_path(name):
    shape_set = shapes.read(DATA / name)
    for lat_axis, lon_axis in (
        _edge_grid(),
        ([90.0 - 0.3 * i for i in range(601)], [0.3 * j for j in range(1200)]),
        ([10.0, -10.0, 45.0, 45.0, 90.0], [190.0, -170.0, 0.0, 12.5, 12.5, 359.9]),
    ):
        lats, lons = _flatten(lat_axis, lon_axis)
        _same_table(
            shapes.contains_regular(shape_set, lat_axis, lon_axis),
            shapes.contains(shape_set, lats, lons),
        )


def test_regular_path_lon_major_layout():
    shape_set = shapes.read(BASIC)
    lat_axis = [35.0 + 0.5 * i for i in range(50)]
    lon_axis = [-15.0 + 0.5 * j for j in range(80)]
    # latitude varies fastest: flat index j * nlat + i
    lats = [la for _ in lon_axis for la in lat_axis]
    lons = [lo for lo in lon_axis for _ in lat_axis]
    expected = shapes.contains(shape_set, lats, lons)
    assert len(expected) > 0
    _same_table(
        shapes.contains_regular(shape_set, lat_axis, lon_axis, lat_major=False),
        expected,
    )


def test_non_finite_points_are_never_inside():
    shape_set = shapes.read(BASIC)
    nan, inf = float("nan"), float("inf")
    lats = [45.0, nan, 45.0, 45.0, inf, 45.0]
    lons = [5.0, 5.0, nan, inf, 5.0, 5.0]
    got = shapes.contains(shape_set, lats, lons)
    _same_table(got, _reference_contains(shape_set, lats, lons))
    assert {i for _, i in _pairs(got)} <= {0, 5}


def test_contains_accepts_numpy_and_arrow_and_caches_the_polygon_set():
    np = pytest.importorskip("numpy")
    shape_set = shapes.read(BASIC)
    assert shape_set._polygon_set is None
    a = shapes.contains(shape_set, np.array([45.0, 0.0]), np.array([5.0, 0.0]))
    built = shape_set._polygon_set
    assert built is not None and len(built) == len(shape_set)
    b = shapes.contains(shape_set, pa.array([45.0, 0.0]), pa.array([5.0, 0.0]))
    assert shape_set._polygon_set is built
    _same_table(a, b)
    with pytest.raises(Exception, match="same length"):
        shapes.contains(shape_set, [1.0], [1.0, 2.0])


def test_empty_inputs():
    shape_set = shapes.read(BASIC)
    assert len(shapes.contains(shape_set, [], [])) == 0
    assert len(shapes.contains_regular(shape_set, [], [1.0])) == 0
    assert len(shapes.contains_regular(shape_set, [45.0], [])) == 0
    assert shapes.contains(shape_set, [], [])["shape_id"].type == pa.uint32()


def test_shared_edge_goes_to_one_polygon_in_cpp():
    doc = {
        "left": {
            "type": "Polygon",
            "coordinates": [[[0, 0], [10, 0], [10, 10], [0, 10], [0, 0]]],
        },
        "right": {
            "type": "Polygon",
            "coordinates": [[[10, 0], [20, 0], [20, 10], [10, 10], [10, 0]]],
        },
        "above": {
            "type": "Polygon",
            "coordinates": [[[0, 10], [10, 10], [10, 20], [0, 20], [0, 10]]],
        },
    }
    shape_set = shapes.read(doc)
    lat_axis = [float(v) for v in range(-5, 26)]
    lon_axis = [float(v) for v in range(-5, 26)]
    got = shapes.contains_regular(shape_set, lat_axis, lon_axis)
    lats, lons = _flatten(lat_axis, lon_axis)
    _same_table(got, shapes.contains(shape_set, lats, lons))
    # the point (lat 5, lon 10) is on the edge between left and right: only the east one has it
    index = lat_axis.index(5.0) * len(lon_axis) + lon_axis.index(10.0)
    assert [s for s, i in _pairs(got) if i == index] == [1]
    # and (lat 10, lon 5), on the edge between left and above, only the north one
    index = lat_axis.index(10.0) * len(lon_axis) + lon_axis.index(5.0)
    assert [s for s, i in _pairs(got) if i == index] == [2]


def test_cpp_matches_shapely_on_random_points():
    shapely = pytest.importorskip("shapely")
    np = pytest.importorskip("numpy")
    for seed, name in enumerate(["basic.geojson", "antimeridian_split.geojson"]):
        shape_set = shapes.read(DATA / name)
        geometries = [
            shapely.geometry.shape(f["geometry"]) for f in _doc(name)["features"]
        ]
        lats, lons = _mixed_random_points(50_000, 20 + seed)
        lons = ((lons + 180) % 360) - 180  # shapely knows nothing of the wrap
        table = shapes.contains(shape_set, lats, lons)
        got: dict[int, set[int]] = {}
        for sid, index in _pairs(table):
            got.setdefault(sid, set()).add(index)
        for s, geometry in enumerate(geometries):
            inside = shapely.contains_xy(geometry, lons, lats)
            far = shapely.distance(shapely.points(lons, lats), geometry.boundary) > 1e-9
            expected = set(np.flatnonzero(inside & far).tolist())
            chosen = got.get(s, set())
            assert {i for i in chosen if far[i]} == expected
            assert all(not far[i] for i in chosen - expected)


def test_cpp_matches_shapely_on_star_polygons():
    shapely = pytest.importorskip("shapely")
    np = pytest.importorskip("numpy")
    doc = _star_polygons(40, 5)
    shape_set = shapes.read(doc)
    geometries = [shapely.geometry.shape(f["geometry"]) for f in doc["features"]]
    lat_axis = np.arange(-90, 90.01, 0.25)
    lon_axis = np.arange(-180, 180, 0.25)
    table = shapes.contains_regular(shape_set, lat_axis, lon_axis)
    lat_grid = np.repeat(lat_axis, len(lon_axis))
    lon_grid = np.tile(lon_axis, len(lat_axis))
    got: dict[int, set[int]] = {}
    for sid, index in _pairs(table):
        got.setdefault(sid, set()).add(index)
    points = shapely.points(lon_grid, lat_grid)
    for s, geometry in enumerate(geometries):
        inside = shapely.contains_xy(geometry, lon_grid, lat_grid)
        far = shapely.distance(points, geometry.boundary) > 1e-9
        expected = set(np.flatnonzero(inside & far).tolist())
        chosen = got.get(s, set())
        assert {i for i in chosen if far[i]} == expected
        assert all(not far[i] for i in chosen - expected)


def test_global_quarter_degree_grid_timing_and_agreement(capsys):
    np = pytest.importorskip("numpy")
    lat_axis = np.linspace(90, -90, 721)
    lon_axis = np.arange(0, 360, 0.25)
    lats = np.repeat(lat_axis, len(lon_axis))
    lons = np.tile(lon_axis, len(lat_axis))
    assert len(lats) == 721 * 1440
    sets = {name: shapes.read(DATA / name) for name in FIXTURES}
    sets["200 stars"] = shapes.read(_star_polygons(200, 3))
    lines = []
    for name, shape_set in sets.items():
        t0 = time.perf_counter()
        banded = shapes.contains(shape_set, lats, lons)
        t1 = time.perf_counter()
        regular = shapes.contains_regular(shape_set, lat_axis, lon_axis)
        t2 = time.perf_counter()
        _same_table(regular, banded)
        assert len(banded) > 0
        lines.append(
            f"{name:42s} {len(banded):>9d} members  contains {t1 - t0:6.3f} s  "
            f"contains_regular {t2 - t1:6.3f} s"
        )
    with capsys.disabled():
        print("\n0.25 degree global grid (1 038 240 points):")
        print("\n".join(lines))
