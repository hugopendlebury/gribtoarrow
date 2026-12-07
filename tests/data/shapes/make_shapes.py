"""Regenerate the shape fixtures used by tests/test_shapes.py.

Run it from the repository root (pyshp is in the dev dependency group):

    uv run --no-sync python tests/data/shapes/make_shapes.py

The output is deterministic: running it again rewrites byte-identical files.

Outputs under tests/data/shapes/:
    basic.geojson                      A (square), B (square overlapping A), H (square with a square hole),
                                       M (MultiPolygon of 2 squares); properties name, code
    antimeridian_unsplit.geojson       one Polygon crossing the antimeridian (lon 170 -> -170)
    antimeridian_split.geojson         the same region as a MultiPolygon split at 180
    polar.geojson                      a ring around the North Pole at 80 N, not closed via the pole
    natural_earth_style_antarctica.geojson   a polygon with an edge along the -90 latitude
    basic.shp / .shx / .dbf / .prj     the basic shapes as a shapefile in WGS84 (GEOGCS)
    basic.zip                          the same four files in a zip
    projected.zip                      the basic shapes in EPSG:3857 (metres), with a projected .prj

Shapefile rings are written with shapefile winding (exterior clockwise, holes counter clockwise); GeoJSON rings
follow RFC 7946 (exterior counter clockwise, holes clockwise). Readers ignore winding either way.
"""

import io
import json
import math
import tempfile
import zipfile
from pathlib import Path

import shapefile

HERE = Path(__file__).resolve().parent

# Fixed timestamps keep the zip members and the dbf header identical from one run to the next.
ZIP_DATE = (2026, 1, 1, 0, 0, 0)
DBF_DATE = (126, 1, 1)  # years since 1900, month, day

WGS84_PRJ = (
    'GEOGCS["GCS_WGS_1984",DATUM["D_WGS_1984",SPHEROID["WGS_1984",6378137.0,298.257223563]],'
    'PRIMEM["Greenwich",0.0],UNIT["Degree",0.0174532925199433]]'
)

WEB_MERCATOR_PRJ = (
    'PROJCS["WGS_1984_Web_Mercator_Auxiliary_Sphere",GEOGCS["GCS_WGS_1984",'
    'DATUM["D_WGS_1984",SPHEROID["WGS_1984",6378137.0,298.257223563]],PRIMEM["Greenwich",0.0],'
    'UNIT["Degree",0.0174532925199433]],PROJECTION["Mercator_Auxiliary_Sphere"],'
    'PARAMETER["False_Easting",0.0],PARAMETER["False_Northing",0.0],'
    'PARAMETER["Central_Meridian",0.0],PARAMETER["Standard_Parallel_1",0.0],'
    'PARAMETER["Auxiliary_Sphere_Type",0.0],UNIT["Meter",1.0]]'
)

EARTH_RADIUS = 6378137.0


def square(x0: float, y0: float, x1: float, y1: float) -> list[list[float]]:
    """A closed ring, counter clockwise."""
    return [[x0, y0], [x1, y0], [x1, y1], [x0, y1], [x0, y0]]


def cw(ring: list[list[float]]) -> list[list[float]]:
    return ring[::-1]


# Each shape is a list of polygons; each polygon is a list of rings (exterior first), GeoJSON winding.
BASIC = [
    ("A", [[square(-10, 40, 10, 50)]]),
    ("B", [[square(0, 45, 20, 55)]]),
    ("H", [[square(60, 0, 80, 20), cw(square(65, 5, 75, 15))]]),
    ("M", [[square(-60, -20, -40, 0)], [square(-30, -30, -20, -20)]]),
]


def mercator(lon: float, lat: float) -> tuple[float, float]:
    x = EARTH_RADIUS * math.radians(lon)
    y = EARTH_RADIUS * math.log(math.tan(math.pi / 4 + math.radians(lat) / 2))
    return round(x, 3), round(y, 3)


def to_projected(shape: list[list[list[list[float]]]]) -> list[list[list[list[float]]]]:
    return [
        [[list(mercator(x, y)) for x, y in ring] for ring in polygon]
        for polygon in shape
    ]


def geojson_geometry(polygons: list[list[list[list[float]]]]) -> dict:
    if len(polygons) == 1:
        return {"type": "Polygon", "coordinates": polygons[0]}
    return {"type": "MultiPolygon", "coordinates": polygons}


def feature(name: str, geometry: dict, code: int) -> dict:
    return {
        "type": "Feature",
        "properties": {"name": name, "code": code},
        "geometry": geometry,
    }


def feature_collection(features: list[dict]) -> dict:
    return {"type": "FeatureCollection", "features": features}


def write_json(name: str, obj: dict) -> None:
    (HERE / name).write_text(json.dumps(obj, indent=2) + "\n", encoding="utf-8")


def write_geojson_files() -> None:
    write_json(
        "basic.geojson",
        feature_collection(
            [
                feature(name, geojson_geometry(polygons), code)
                for code, (name, polygons) in enumerate(BASIC, start=1)
            ]
        ),
    )

    unsplit = [[170, -10], [-170, -10], [-170, 10], [170, 10], [170, -10]]
    write_json(
        "antimeridian_unsplit.geojson",
        feature_collection(
            [feature("PAC", {"type": "Polygon", "coordinates": [unsplit]}, 1)]
        ),
    )

    split = [
        [[[170, -10], [180, -10], [180, 10], [170, 10], [170, -10]]],
        [[[-180, -10], [-170, -10], [-170, 10], [-180, 10], [-180, -10]]],
    ]
    write_json(
        "antimeridian_split.geojson",
        feature_collection([feature("PAC", geojson_geometry(split), 1)]),
    )

    polar_ring = [[0, 80], [90, 80], [180, 80], [-90, 80], [0, 80]]
    write_json(
        "polar.geojson",
        feature_collection(
            [feature("NPOLE", {"type": "Polygon", "coordinates": [polar_ring]}, 1)]
        ),
    )

    antarctica = [
        [-180, -60],
        [-90, -60],
        [0, -60],
        [90, -60],
        [180, -60],
        [180, -90],
        [-180, -90],
        [-180, -60],
    ]
    write_json(
        "natural_earth_style_antarctica.geojson",
        feature_collection(
            [feature("AQ", {"type": "Polygon", "coordinates": [antarctica]}, 1)]
        ),
    )


def write_shapefile(
    base: Path, shapes: list[tuple[str, list]], prj: str
) -> dict[str, bytes]:
    """Write base.shp/.shx/.dbf/.prj and return their bytes, keyed by suffix."""
    with tempfile.TemporaryDirectory() as tmp:
        target = Path(tmp) / base.name
        with shapefile.Writer(str(target), shapeType=shapefile.POLYGON) as w:
            w.field("name", "C", size=10)
            w.field("code", "N", size=4, decimal=0)
            for code, (name, polygons) in enumerate(shapes, start=1):
                points: list[list[float]] = []
                parts: list[int] = []
                for polygon in polygons:
                    for ring in polygon:
                        parts.append(len(points))
                        points.extend(cw(ring))
                s = shapefile.Shape(shapefile.POLYGON, points=points, parts=parts)
                w.shape(s)
                w.record(name, code)
        out = {}
        for suffix in (".shp", ".shx", ".dbf"):
            data = bytearray((Path(tmp) / (base.name + suffix)).read_bytes())
            if suffix == ".dbf":
                data[1:4] = bytes(DBF_DATE)
            out[suffix] = bytes(data)
        out[".prj"] = (prj + "\n").encode("ascii")
    return out


def write_zip(path: Path, members: dict[str, bytes]) -> None:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, data in members.items():
            info = zipfile.ZipInfo(name, date_time=ZIP_DATE)
            info.compress_type = zipfile.ZIP_DEFLATED
            zf.writestr(info, data)
    path.write_bytes(buf.getvalue())


def write_shapefile_files() -> None:
    basic = write_shapefile(HERE / "basic", BASIC, WGS84_PRJ)
    for suffix, data in basic.items():
        (HERE / ("basic" + suffix)).write_bytes(data)
    write_zip(HERE / "basic.zip", {"basic" + s: d for s, d in basic.items()})

    projected_shapes = [(name, to_projected(polygons)) for name, polygons in BASIC]
    projected = write_shapefile(HERE / "projected", projected_shapes, WEB_MERCATOR_PRJ)
    write_zip(
        HERE / "projected.zip", {"projected" + s: d for s, d in projected.items()}
    )


def main() -> None:
    write_geojson_files()
    write_shapefile_files()


if __name__ == "__main__":
    main()
