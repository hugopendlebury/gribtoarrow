"""Reading polygon shapes (GeoJSON, shapefiles, WKT / WKB, ``__geo_interface__``) for ``with_shapes``.

`read` turns any of the inputs of ``docs/plans/shapes.md`` section 2 into a `ShapeSet`: labels, properties and
the normalised geometry in GeoArrow's native MultiPolygon layout (float64 ``x`` / ``y`` plus three offset arrays).
Parsing needs no extra dependency, except for shapefiles (pyshp), WKT / WKB (shapely) and projected coordinate
systems (pyproj), which are imported only when an input needs them.

`_reference_contains` is the pure Python point-in-polygon test the C++ implementation must match bit for bit.
"""

from __future__ import annotations

import importlib
import io
import json
import math
import os
import re
import zipfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal

import pyarrow as pa

from . import _coords, _core

__all__ = ["ShapeSet", "contains", "contains_regular", "read", "representative_points"]

_GEOJSON_TYPES = {"Polygon", "MultiPolygon", "Feature", "FeatureCollection"}
_RESERVED_COLUMNS = frozenset(
    {
        "shape_id",
        "shape",
        "parameterId",
        "modelNo",
        "forecast_date",
        "datetime",
        "latitude",
        "longitude",
        "value",
        "message_id",
        "shortName",
        "step",
        "level",
        "typeOfLevel",
    }
)
_PROJECTED_PRJ = ("PROJCS", "PROJCRS", "PROJECTEDCRS")
_ZIP_INNER = re.compile(r"^(.*\.zip)[/\\](.+)$", re.IGNORECASE)


@dataclass(eq=False)
class ShapeSet:
    """Shapes in GeoArrow's native MultiPolygon layout, ready for the point-in-polygon test.

    Rings are stored implicitly closed (no closing duplicate) and normalised as in section 3 of the plan.
    ``ring_offsets`` index into ``x`` / ``y``, ``part_offsets`` into rings (exterior ring first) and
    ``shape_offsets`` into parts. ``properties`` has one row per shape and no columns unless properties were
    asked for. ``bbox`` has columns minx, miny, maxx, maxy.
    """

    labels: list[str]
    properties: pa.Table
    x: pa.Array
    y: pa.Array
    ring_offsets: pa.Array
    part_offsets: pa.Array
    shape_offsets: pa.Array
    bbox: pa.Table
    # the built C++ PolygonSet, cached by `contains` / `contains_regular`
    _polygon_set: Any = field(default=None, repr=False)

    def __len__(self) -> int:
        return len(self.labels)


@dataclass
class _Item:
    geometry: Any
    properties: dict[str, Any]
    fid: Any = None
    key: str | None = None


def _import(name: str, message: str) -> Any:
    try:
        return importlib.import_module(name)
    except ImportError as exc:
        raise ImportError(message) from exc


def _pyshp() -> Any:
    return _import(
        "shapefile", "Reading shapefiles needs pyshp: pip install 'gribtoarrow[shapes]'"
    )


def _shapely() -> Any:
    return _import("shapely", "WKT / WKB shapes need shapely: pip install shapely")


def _pyproj() -> Any | None:
    try:
        return importlib.import_module("pyproj")
    except ImportError:
        return None


# --------------------------------------------------------------------------------------------------------------
# CRS


def _crs_name(prj: str) -> str:
    match = re.search(r'"([^"]*)"', prj)
    return match.group(1) if match else prj.strip()[:40]


def _projected_error(src: str, name: str) -> ValueError:
    return ValueError(
        f"The shapes in '{src}' are in a projected coordinate system ({name}): install pyproj "
        "(pip install pyproj) to reproject them, or reproject them to WGS84 (EPSG:4326) first"
    )


def _reproject(items: list[_Item], crs: Any) -> None:
    """Reproject the geometries of `items` in place from `crs` (a pyproj CRS) to WGS84 lon / lat."""
    pyproj = _pyproj()
    assert pyproj is not None
    transformer = pyproj.Transformer.from_crs(crs, 4326, always_xy=True)

    def ring(points: Sequence[Sequence[float]]) -> list[list[float]]:
        xs, ys = transformer.transform([p[0] for p in points], [p[1] for p in points])
        return [[a, b] for a, b in zip(xs, ys, strict=True)]

    for item in items:
        geometry = item.geometry
        if not isinstance(geometry, Mapping):
            continue
        kind = geometry.get("type")
        coordinates = geometry.get("coordinates")
        if kind == "Polygon":
            new: Any = [ring(r) for r in coordinates]
        elif kind == "MultiPolygon":
            new = [[ring(r) for r in polygon] for polygon in coordinates]
        else:
            continue
        item.geometry = {"type": kind, "coordinates": new}


def _prj_to_crs(prj: str | None, src: str) -> Any | None:
    """None for geographic (or missing) .prj text, else the pyproj CRS (raises without pyproj)."""
    if prj is None or not prj.strip():
        return None
    if not prj.lstrip().upper().startswith(_PROJECTED_PRJ):
        return None
    pyproj = _pyproj()
    if pyproj is None:
        raise _projected_error(src, _crs_name(prj))
    return pyproj.CRS.from_wkt(prj)


def _is_wgs84_name(name: str) -> bool:
    upper = name.upper()
    return "CRS84" in upper or upper.endswith("4326")


def _geojson_crs(document: Mapping[str, Any], src: str) -> Any | None:
    """The legacy GeoJSON `crs` member: None for CRS84 / EPSG:4326 (or absent), else a pyproj CRS."""
    crs = document.get("crs")
    if not isinstance(crs, Mapping):
        return None
    properties = crs.get("properties")
    name = properties.get("name") if isinstance(properties, Mapping) else None
    if not isinstance(name, str) or _is_wgs84_name(name):
        return None
    pyproj = _pyproj()
    if pyproj is None:
        raise _projected_error(src, name)
    return pyproj.CRS.from_user_input(name)


# --------------------------------------------------------------------------------------------------------------
# Resolving the input forms into items


def _feature_items(document: Mapping[str, Any], src: str) -> list[_Item]:
    kind = document.get("type")
    crs = _geojson_crs(document, src)
    if kind == "FeatureCollection":
        items = [_feature_item(feature) for feature in document.get("features") or []]
    elif kind == "Feature":
        items = [_feature_item(document)]
    else:
        items = [_Item(document, {})]
    if crs is not None:
        _reproject(items, crs)
    return items


def _feature_item(feature: Mapping[str, Any]) -> _Item:
    if feature.get("type") != "Feature":
        return _Item(feature, {})
    fid = feature.get("id")
    return _Item(
        feature.get("geometry"),
        dict(feature.get("properties") or {}),
        None if fid is None else fid,
    )


def _from_mapping(document: Mapping[str, Any], src: str) -> list[_Item]:
    if "type" in document:
        # Polygon, MultiPolygon, Feature, FeatureCollection; any other type is rejected per shape later
        return _feature_items(document, src)
    items: list[_Item] = []
    for key, value in document.items():
        found = _resolve(value, f"{src}[{key!r}]")
        if len(found) != 1:
            raise ValueError(
                f"The value of '{key}' must be exactly one shape, got {len(found)}"
            )
        found[0].key = str(key)
        items.append(found[0])
    return items


def _load_geojson(text: str | bytes, src: str) -> list[_Item]:
    document = json.loads(text)
    if not isinstance(document, Mapping) or "type" not in document:
        raise ValueError(
            f"'{src}' is not a GeoJSON Geometry, Feature or FeatureCollection"
        )
    return _feature_items(document, src)


def _wkt_or_wkb(value: Any, src: str, *, wkb: bool) -> list[_Item]:
    shapely = _shapely()
    geometry = shapely.from_wkb(bytes(value)) if wkb else shapely.from_wkt(value)
    return [_Item(geometry.__geo_interface__, {})]


def _shapefile_items(shp: Any, dbf: Any, prj: str | None, src: str) -> list[_Item]:
    crs = _prj_to_crs(prj, src)
    pyshp = _pyshp()
    kwargs: dict[str, Any] = {"shp": shp}
    if dbf is not None:
        kwargs["dbf"] = dbf
    items: list[_Item] = []
    with pyshp.Reader(**kwargs) as reader:
        shapes = reader.shapes()
        records = reader.records() if dbf is not None else [None] * len(shapes)
        for shape, record in zip(shapes, records, strict=True):
            properties = record.as_dict() if record is not None else {}
            items.append(_Item(shape.__geo_interface__, properties))
    if crs is not None:
        _reproject(items, crs)
    return items


def _read_text(path: str) -> str | None:
    try:
        with open(path, encoding="utf-8", errors="replace") as handle:
            return handle.read()
    except OSError:
        return None


def _load_shp(path: str) -> list[_Item]:
    stem = path[:-4]
    dbf = next((stem + s for s in (".dbf", ".DBF") if os.path.isfile(stem + s)), None)
    prj = next(
        (t for s in (".prj", ".PRJ") if (t := _read_text(stem + s)) is not None), None
    )
    with open(path, "rb") as shp_handle:
        shp = io.BytesIO(shp_handle.read())
    dbf_io = None
    if dbf is not None:
        with open(dbf, "rb") as dbf_handle:
            dbf_io = io.BytesIO(dbf_handle.read())
    return _shapefile_items(shp, dbf_io, prj, path)


def _load_zip(path: str, inner: str | None, src: str) -> list[_Item]:
    with zipfile.ZipFile(path) as archive:
        names = archive.namelist()
        shps = sorted(n for n in names if n.lower().endswith(".shp"))
        if inner is not None:
            wanted = inner.replace("\\", "/")
            if wanted not in names:
                raise FileNotFoundError(f"{wanted} not found in {path}")
            shp_name = wanted
        elif len(shps) == 1:
            shp_name = shps[0]
        elif not shps:
            raise ValueError(f"No .shp file in '{path}'")
        else:
            listing = ", ".join(shps)
            raise ValueError(
                f"'{path}' holds several shapefiles ({listing}): select one with '{path}/<name>.shp'"
            )
        stem = shp_name[:-4]
        by_lower = {n.lower(): n for n in names}

        def member(suffix: str) -> bytes | None:
            found = by_lower.get((stem + suffix).lower())
            return archive.read(found) if found is not None else None

        shp = io.BytesIO(archive.read(shp_name))
        dbf_bytes = member(".dbf")
        prj_bytes = member(".prj")
    prj = prj_bytes.decode("utf-8", errors="replace") if prj_bytes is not None else None
    return _shapefile_items(
        shp, io.BytesIO(dbf_bytes) if dbf_bytes is not None else None, prj, src
    )


def _from_path(path: str) -> list[_Item]:
    suffix = os.path.splitext(path)[1].lower()
    if suffix in (".geojson", ".json"):
        with open(path, encoding="utf-8") as handle:
            return _load_geojson(handle.read(), path)
    if suffix == ".shp":
        _pyshp()
        return _load_shp(path)
    if suffix == ".zip":
        _pyshp()
        return _load_zip(path, None, path)
    raise ValueError(
        f"Unknown shapes file type '{suffix}': use .geojson, .json, .shp or .zip"
    )


def _from_str(text: str, src: str) -> list[_Item]:
    try:
        is_file = os.path.isfile(text)
    except (OSError, ValueError):  # too long for a path, embedded NUL: it is text
        is_file = False
    if is_file:
        return _from_path(text)
    stripped = text.strip()
    if stripped.startswith("{"):
        return _load_geojson(stripped, src)
    if stripped.upper().startswith(("POLYGON", "MULTIPOLYGON")):
        return _wkt_or_wkb(stripped, src, wkb=False)
    inside = _ZIP_INNER.match(text)
    if inside is not None and os.path.isfile(inside.group(1)):
        _pyshp()
        return _load_zip(inside.group(1), inside.group(2), text)
    raise FileNotFoundError(text)


def _from_geo_interface(obj: Any, src: str) -> list[_Item]:
    crs = getattr(obj, "crs", None)
    if (
        crs is not None
        and getattr(crs, "is_projected", False)
        and hasattr(obj, "to_crs")
    ):
        obj = obj.to_crs(4326)
    document = obj.__geo_interface__
    if not isinstance(document, Mapping):
        raise TypeError(f"{src}.__geo_interface__ is not a mapping")
    return _from_mapping(document, src)


def _resolve(shapes: Any, src: str = "shapes") -> list[_Item]:
    if isinstance(shapes, os.PathLike):
        path = os.fspath(shapes)
        if isinstance(path, bytes):
            path = os.fsdecode(path)
        if os.path.isfile(path):
            return _from_path(path)
        raise FileNotFoundError(path)
    if isinstance(shapes, str):
        return _from_str(shapes, src)
    if isinstance(shapes, bytes | bytearray | memoryview):
        return _wkt_or_wkb(shapes, src, wkb=True)
    if isinstance(shapes, Mapping):
        return _from_mapping(shapes, src)
    if hasattr(shapes, "__geo_interface__"):
        return _from_geo_interface(shapes, src)
    if isinstance(shapes, list | tuple):
        items: list[_Item] = []
        for i, element in enumerate(shapes):
            items.extend(_resolve(element, f"{src}[{i}]"))
        return items
    raise TypeError(f"Can not read shapes from a {type(shapes).__name__}")


# --------------------------------------------------------------------------------------------------------------
# Normalisation (section 3)


def _is_pole(lat: float) -> bool:
    return abs(lat) == 90


def _normalise_ring(
    raw: Sequence[Sequence[float]], shape: int
) -> tuple[list[float], list[float]]:
    """One ring to continuous, implicitly closed, finite (lon, lat) lists."""
    points: list[tuple[float, float]] = []
    for position in raw:
        x, y = float(position[0]), float(position[1])
        if not (math.isfinite(x) and math.isfinite(y)):
            raise ValueError(f"Shape {shape} has a non finite coordinate")
        points.append((x, y))
    if points and points[0] != points[-1]:
        points.append(points[0])
    if len(points) < 4:
        raise ValueError(f"Shape {shape} has a ring with fewer than 4 positions")

    # consecutive duplicates (this keeps the closing vertex, which is dropped at the end)
    deduped = [points[0]]
    for point in points[1:]:
        if point != deduped[-1]:
            deduped.append(point)

    # antimeridian unwrap; done on the closed ring so that the closing vertex follows the same shifts
    xs = [deduped[0][0]]
    ys = [deduped[0][1]]
    shift = 0.0
    for i in range(1, len(deduped)):
        (x0, y0), (x1, y1) = deduped[i - 1], deduped[i]
        delta = x1 - x0
        if abs(delta) > 180 and not (_is_pole(y0) and _is_pole(y1)):
            shift += -360.0 * (1.0 if delta > 0 else -1.0)
        xs.append(x1 + shift)
        ys.append(y1)

    if abs(xs[-1] - xs[0]) > 180:
        # the ring encircles a pole: here xs[-1] is first + (+-360), the closing vertex after unwrapping
        mean_lat = sum(ys[:-1]) / len(ys[:-1])
        if mean_lat == 0:
            raise ValueError(f"Shape {shape} has a ring around a pole on the equator")
        pole = 90.0 if mean_lat > 0 else -90.0
        xs.extend((xs[-1], xs[0]))
        ys.extend((pole, pole))
    else:
        xs.pop()
        ys.pop()
    return xs, ys


def _polygons_of(geometry: Any, shape: int) -> list[Any]:
    kind = geometry.get("type") if isinstance(geometry, Mapping) else None
    if kind not in ("Polygon", "MultiPolygon"):
        name = "None" if geometry is None else str(kind)
        raise ValueError(
            f"Shape {shape} is a {name}: only Polygon and MultiPolygon shapes are supported"
        )
    coordinates = geometry["coordinates"]
    polygons = [coordinates] if kind == "Polygon" else list(coordinates)
    polygons = [p for p in polygons if len(p) > 0]
    if not polygons:
        raise ValueError(f"Shape {shape} is empty")
    return polygons


def _labels(items: list[_Item], label: str | Sequence[str] | None) -> list[str]:
    n = len(items)
    if label is not None and any(item.key is not None for item in items):
        raise ValueError("label can not be given with a {label: shape} mapping")
    if isinstance(label, str):
        out = []
        for i, item in enumerate(items):
            value = item.properties.get(label)
            if value is None:
                raise KeyError(f"Shape {i} has no property '{label}'")
            out.append(str(value))
        return out
    if label is not None:
        names = [str(name) for name in label]
        if len(names) != n:
            raise ValueError(f"label has {len(names)} names for {n} shapes")
        return names
    keyless = [item for item in items if item.key is None]
    use_ids = all(item.fid is not None for item in keyless)
    return [
        item.key if item.key is not None else (str(item.fid) if use_ids else str(i))
        for i, item in enumerate(items)
    ]


def _column(values: list[Any]) -> pa.Array:
    try:
        return pa.array(values)
    except (
        pa.ArrowInvalid,
        pa.ArrowTypeError,
        pa.ArrowNotImplementedError,
        OverflowError,
    ):
        return pa.array([None if v is None else str(v) for v in values], pa.string())


def _properties(items: list[_Item], properties: Sequence[str] | bool) -> pa.Table:
    if properties is False:
        return pa.table({})
    if properties is True:
        keys: list[str] = []
        for item in items:
            for key in item.properties:
                if key not in keys:
                    keys.append(key)
    elif isinstance(properties, str):
        keys = [properties]
    else:
        keys = list(properties)
    for key in keys:
        if key in _RESERVED_COLUMNS:
            raise ValueError(f"Property '{key}' clashes with an output column")
    return pa.table(
        {key: _column([item.properties.get(key) for item in items]) for key in keys}
    )


def read(
    shapes: Any,
    label: str | Sequence[str] | None = None,
    properties: Sequence[str] | bool = False,
) -> ShapeSet:
    """Read shapes from any input form of ``with_shapes`` into a `ShapeSet`.

    `shapes` may be a path (.geojson, .json, .shp, .zip), GeoJSON text or dict, WKT / WKB (needs shapely), a
    ``{label: shape}`` mapping, an object with ``__geo_interface__``, or a list of those. Only Polygon and
    MultiPolygon shapes are accepted. See ``docs/plans/shapes.md`` for the labelling and CRS rules.
    """
    items = _resolve(shapes)
    if not items:
        raise ValueError("No shapes given")
    labels = _labels(items, label)
    table = _properties(items, properties)

    x: list[float] = []
    y: list[float] = []
    ring_offsets = [0]
    part_offsets = [0]
    shape_offsets = [0]
    boxes: list[tuple[float, float, float, float]] = []
    for i, item in enumerate(items):
        polygons = _polygons_of(item.geometry, i)
        for polygon in polygons:
            for ring in polygon:
                rx, ry = _normalise_ring(ring, i)
                x.extend(rx)
                y.extend(ry)
                ring_offsets.append(len(x))
            part_offsets.append(len(ring_offsets) - 1)
        shape_offsets.append(len(part_offsets) - 1)
        start = ring_offsets[part_offsets[shape_offsets[i]]]
        sx, sy = x[start:], y[start:]
        boxes.append((min(sx), min(sy), max(sx), max(sy)))

    bbox = pa.table(
        {
            "minx": pa.array([b[0] for b in boxes], pa.float64()),
            "miny": pa.array([b[1] for b in boxes], pa.float64()),
            "maxx": pa.array([b[2] for b in boxes], pa.float64()),
            "maxy": pa.array([b[3] for b in boxes], pa.float64()),
        }
    )
    return ShapeSet(
        labels=labels,
        properties=table,
        x=pa.array(x, pa.float64()),
        y=pa.array(y, pa.float64()),
        ring_offsets=pa.array(ring_offsets, pa.int64()),
        part_offsets=pa.array(part_offsets, pa.int64()),
        shape_offsets=pa.array(shape_offsets, pa.int64()),
        bbox=bbox,
    )


# --------------------------------------------------------------------------------------------------------------
# Derived data


def _wrap_lons(lons: Sequence[float]) -> list[float]:
    """``lons`` wrapped into [-180, 180) by `normalise_lonlat`, with the same rule as everywhere else."""
    return _coords.normalise_lonlat(lons, lons, lon_range="-180..180", invalid_lat="null")[1].to_pylist()


def representative_points(shape_set: ShapeSet) -> tuple[list[float], list[float]]:
    """(latitudes, longitudes) of the representative point of each shape, for ``if_empty="nearest"``.

    It is the vertex mean of the exterior ring of the part with the largest bbox area (the first one on ties),
    with the longitude wrapped to [-180, 180).
    """
    x = shape_set.x.to_pylist()
    y = shape_set.y.to_pylist()
    rings = shape_set.ring_offsets.to_pylist()
    parts = shape_set.part_offsets.to_pylist()
    shapes = shape_set.shape_offsets.to_pylist()
    lats: list[float] = []
    lons: list[float] = []
    for s in range(len(shapes) - 1):
        best_area = -1.0
        best = (0, 0)
        for p in range(shapes[s], shapes[s + 1]):
            lo, hi = rings[parts[p]], rings[parts[p] + 1]
            area = (max(x[lo:hi]) - min(x[lo:hi])) * (max(y[lo:hi]) - min(y[lo:hi]))
            if area > best_area:
                best_area, best = area, (lo, hi)
        lo, hi = best
        lons.append(sum(x[lo:hi]) / (hi - lo))
        lats.append(sum(y[lo:hi]) / (hi - lo))
    return lats, _wrap_lons(lons)


def _polygon_set(shape_set: ShapeSet) -> _core.PolygonSet:
    """The C++ `PolygonSet` of `shape_set`, built on first use and cached on it."""
    if shape_set._polygon_set is None:
        shape_set._polygon_set = _core.PolygonSet(
            shape_set.x,
            shape_set.y,
            shape_set.ring_offsets,
            shape_set.part_offsets,
            shape_set.shape_offsets,
        )
    return shape_set._polygon_set


def _as_float64(values: Any) -> pa.Array:
    array = values if isinstance(values, pa.Array) else pa.array(values)
    if isinstance(array, pa.ChunkedArray):  # pragma: no cover - defensive
        array = array.combine_chunks()
    return array if array.type == pa.float64() else array.cast(pa.float64())


_CELLS = ("centre", "touched", "fraction")
_STRUCTURED_GRID_ERROR = (
    "cells='touched'/'fraction' needs a structured grid; use cells='centre'"
)

_CELLS_DOC = """
    `cells` chooses which grid cells count as inside a shape (``docs/plans/shapes.md`` section 2a):

    - ``"centre"`` (**the default**): the grid point, the cell centre, is inside the shape. A point on an edge
      shared by two shapes belongs to exactly one of them. This is the regionmask / rasterio
      ``all_touched=False`` rule. The result has no ``fraction`` column and is bit identical to the output
      without the argument.
    - ``"touched"``: the cell polygon and the shape overlap with positive area (cells that only share a corner
      or an edge with the outline do not count). A cell on a border belongs to every shape it overlaps, so
      neighbouring shapes can both list it. Like rasterio ``all_touched=True``. No ``fraction`` column.
    - ``"fraction"``: as ``"touched"``, plus the column ``fraction`` (float32, in (0, 1]): the exact fraction of
      the cell area inside the shape, computed planar in lon/lat (weight by cos(latitude) yourself for
      area weighted means). Holes are subtracted and the parts of a multipolygon added.

    The cells are bounded by the midpoints between neighbouring grid points (outer edges mirrored, latitudes
    clamped to +-90, a global longitude axis wraps) or, for a 2-D layout, by the mean of the 4 surrounding
    centres. Grids without such a layout (unstructured, reduced Gaussian, ...) raise
    ``ValueError("cells='touched'/'fraction' needs a structured grid; use cells='centre'")``.
    Only the cells crossed by the outline are clipped: the others are accepted or skipped without clipping.
"""


def _check_cells(cells: str) -> None:
    if cells not in _CELLS:
        raise ValueError("cells must be 'centre', 'touched' or 'fraction'")


def _cells_table(out: Any, cells: str) -> pa.Table:
    table = pa.table(out)
    return table if cells == "fraction" else table.drop_columns(["fraction"])


def _structured(call: Any, *args: Any) -> Any:
    try:
        return call(*args)
    except _core.InvalidSchemaException as e:
        if str(e) == _STRUCTURED_GRID_ERROR:
            raise ValueError(_STRUCTURED_GRID_ERROR) from None
        raise


def contains(
    shape_set: ShapeSet,
    lats: Any,
    lons: Any,
    cells: Literal["centre", "touched", "fraction"] = "centre",
    shape: tuple[int, int] | None = None,
) -> pa.Table:
    """The (shape, cell) memberships of the points (lats[i], lons[i]) in the shapes of `shape_set`.

    Returns a table with columns ``shape_id`` (uint32) and ``point_index`` (int64), plus ``fraction`` (float32)
    for ``cells="fraction"``, sorted by shape and then point. A point inside several shapes appears once for
    each of them. With the default ``cells="centre"`` the rule is the one of section 3 of
    ``docs/plans/shapes.md`` (a point on an edge shared by two shapes belongs to the east / north one), the
    result is bit identical to `_reference_contains`, and the GIL is released while it runs.
    {cells_doc}
    For ``"touched"`` and ``"fraction"`` on a curvilinear (or any 2-D) grid, give ``shape=(nj, ni)``: `lats` and
    `lons` are then the flattened (C order, ``point_index = j * ni + i``) 2-D arrays of the centres, and
    ``len(lats)`` must equal ``nj * ni``. Without `shape` the cells cannot be built and the structured grid
    error is raised (for a product of 1-D axes use `contains_regular`). `shape` is ignored for ``"centre"``.
    """
    _check_cells(cells)
    ps = _polygon_set(shape_set)
    flat_lats, flat_lons = _as_float64(lats), _as_float64(lons)
    if cells == "centre":
        return pa.table(ps.contains(flat_lats, flat_lons))
    if shape is None:
        raise ValueError(_STRUCTURED_GRID_ERROR)
    nj, ni = shape
    if nj * ni != len(flat_lats) or len(flat_lats) != len(flat_lons):
        raise ValueError(
            "shape=(nj, ni) must match the number of points and lats / lons must have the same length"
        )
    return _cells_table(_structured(ps.cells_grid, flat_lats, flat_lons, nj, ni), cells)


def contains_regular(
    shape_set: ShapeSet,
    lat_axis: Any,
    lon_axis: Any,
    lat_major: bool = True,
    cells: Literal["centre", "touched", "fraction"] = "centre",
) -> pa.Table:
    """`contains` for the grid that is the product of the 1-D axes `lat_axis` and `lon_axis`.

    ``point_index`` is ``i * len(lon_axis) + j`` when `lat_major` (the default: latitude varies slowest, C order
    of a (lat, lon) array), else ``j * len(lat_axis) + i``. The result equals `contains` on the flattened grid.
    It scans each latitude row once instead of testing every point, so it is much faster on large grids.
    {cells_doc}
    The axes must be strictly monotonic with at least 2 points for ``"touched"`` and ``"fraction"``.
    """
    _check_cells(cells)
    ps = _polygon_set(shape_set)
    lat, lon = _as_float64(lat_axis), _as_float64(lon_axis)
    if cells == "centre":
        return pa.table(ps.contains_regular(lat, lon, lat_major))
    return _cells_table(_structured(ps.cells_regular, lat, lon, lat_major), cells)


contains.__doc__ = (contains.__doc__ or "").replace("{cells_doc}", _CELLS_DOC)
contains_regular.__doc__ = (contains_regular.__doc__ or "").replace(
    "{cells_doc}", _CELLS_DOC
)


def _reference_contains(shape_set: ShapeSet, lats: Any, lons: Any) -> pa.Table:
    """Pure Python point-in-polygon test of section 3, for tests only (slow).

    Returns columns shape_id (uint32) and point_index (int64), sorted by shape then point. The crossing
    expression must stay identical (operand order included) to the one in the C++ implementation.
    """
    lat_list = [float(v) for v in pa.array(lats).to_pylist()]
    lon_list = [float(v) for v in pa.array(lons).to_pylist()]
    if len(lat_list) != len(lon_list):
        raise ValueError("lats and lons must have the same length")
    x = shape_set.x.to_pylist()
    y = shape_set.y.to_pylist()
    rings = shape_set.ring_offsets.to_pylist()
    parts = shape_set.part_offsets.to_pylist()
    shapes = shape_set.shape_offsets.to_pylist()
    boxes = shape_set.bbox.to_pydict()

    low, high = -90.0 + 1e-9, 90.0 - 1e-9
    points = []
    for index, (lat, lon) in enumerate(zip(lat_list, lon_list, strict=True)):
        py = min(max(lat, low), high)
        # not `normalise_lonlat`: this is the arithmetic of the C++ test (polygons.hpp), bit for bit, so that a grid
        # point exactly on a polygon edge falls on the same side in both. `normalise_lonlat` leaves a longitude inside
        # [-180, 180) untouched, this form can move it by an ulp.
        px0 = ((lon + 180.0) % 360.0) - 180.0
        points.append((index, py, (px0, px0 + 360.0, px0 - 360.0)))

    shape_ids: list[int] = []
    point_index: list[int] = []
    for s in range(len(shapes) - 1):
        minx, miny, maxx, maxy = (
            boxes["minx"][s],
            boxes["miny"][s],
            boxes["maxx"][s],
            boxes["maxy"][s],
        )
        for index, py, candidates in points:
            if py < miny or py > maxy:
                continue
            hit = False
            for px in candidates:
                if px < minx or px > maxx:
                    continue
                for p in range(shapes[s], shapes[s + 1]):
                    inside = False
                    for r in range(parts[p], parts[p + 1]):
                        lo, hi = rings[r], rings[r + 1]
                        x1, y1 = x[hi - 1], y[hi - 1]
                        for k in range(lo, hi):
                            x2, y2 = x[k], y[k]
                            if (y1 > py) != (y2 > py) and px < x1 + (py - y1) * (
                                x2 - x1
                            ) / (y2 - y1):
                                inside = not inside
                            x1, y1 = x2, y2
                    if inside:
                        hit = True
                        break
                if hit:
                    break
            if hit:
                shape_ids.append(s)
                point_index.append(index)
    return pa.table(
        {
            "shape_id": pa.array(shape_ids, pa.uint32()),
            "point_index": pa.array(point_index, pa.int64()),
        }
    )
