"""``with_locations(nearest=, max_distance=, neighbours=, interpolate=)`` on GRIB and Zarr: the nearest grid point which
has a value, k neighbours with a ``rank`` column, inverse distance weighting, and the same answers from both formats.

The masked field is ``tests/missing_values.grib`` (a bitmap marks about 30% of the 0.25 degree grid as missing; the two
messages have different masks and earth radii). Its grid is copied to a small Zarr store with NaN in the masked cells.
Everything is checked against a brute force restatement of the rules written here, not against the code under test.
"""

import json
import math
import random
import struct
from pathlib import Path

import pyarrow as pa
import pytest
from test_zarr_locations import eccodes_distance
from test_zarr_partial import one_point
from test_zarr_reader import open_store

from gribtoarrow import GribReader, ZarrReader, _core

pytestmark = pytest.mark.skipif(not hasattr(_core, "ZarrArray"), reason="built without Zarr support")

GRIB = Path(__file__).resolve().parent / "missing_values.grib"


# ---- fixtures ------------------------------------------------------------------------------------------------------


def _write_zarr(root: Path, lat, lon, values, radius_m):
    """A v2 store, uncompressed, one 2-D variable ``sst`` over (latitude, longitude); NaN is the fill value."""
    root.mkdir(parents=True)
    (root / ".zgroup").write_text(json.dumps({"zarr_format": 2}))

    def array(name, shape, data, dims, attrs):
        (root / name).mkdir()
        (root / name / ".zarray").write_text(
            json.dumps(
                {
                    "shape": shape,
                    "chunks": shape,
                    "dtype": "<f8",
                    "fill_value": "NaN",
                    "order": "C",
                    "filters": None,
                    "dimension_separator": ".",
                    "compressor": None,
                    "zarr_format": 2,
                }
            )
        )
        (root / name / ".zattrs").write_text(
            json.dumps({**attrs, "_ARRAY_DIMENSIONS": dims})
        )
        (root / name / ".".join("0" * len(shape))).write_bytes(
            struct.pack(f"<{len(data)}d", *data)
        )

    array(
        "latitude",
        [len(lat)],
        lat,
        ["latitude"],
        {"units": "degrees_north", "standard_name": "latitude"},
    )
    array(
        "longitude",
        [len(lon)],
        lon,
        ["longitude"],
        {"units": "degrees_east", "standard_name": "longitude"},
    )
    array(
        "sst",
        [len(lat), len(lon)],
        values,
        ["latitude", "longitude"],
        {"units": "K", "grid_mapping": "crs"},
    )
    (root / "crs").mkdir()
    (root / "crs" / ".zarray").write_text(
        json.dumps(
            {
                "shape": [],
                "chunks": [],
                "dtype": "<i4",
                "fill_value": 0,
                "order": "C",
                "filters": None,
                "compressor": None,
                "zarr_format": 2,
            }
        )
    )
    (root / "crs" / ".zattrs").write_text(
        json.dumps({"earth_radius": radius_m, "_ARRAY_DIMENSIONS": []})
    )
    (root / "crs" / "0").write_bytes(struct.pack("<i", 0))
    return root


class Grid:
    """The grid and values of one message of the masked GRIB, as the brute force sees them."""

    def __init__(self, tmp: Path, index: int):
        self.index = index
        message = list(GribReader(str(GRIB)))[index]
        data = message.get_data().to_pydict()
        self.lat, self.lon = data["Latitudes"], data["Longitudes"]
        self.values = [math.nan if v is None else v for v in data["Values"]]
        self.radius = message.try_get_key("radius") / 1000.0
        ni = message.try_get_key("Ni")
        self.axis_lon = self.lon[:ni]
        self.axis_lat = self.lat[::ni]
        self.zarr = _write_zarr(
            tmp / f"masked{index}.zarr",
            self.axis_lat,
            self.axis_lon,
            self.values,
            self.radius * 1000.0,
        )

    def grib(self, locations, **options):
        reader = GribReader(str(GRIB)).with_locations(locations, **options)
        return pa.Table.from_batches(
            list(reader)[self.index].get_data_with_locations().to_batches()
        )

    def zarr_table(self, locations, **options):
        reader = ZarrReader(self.zarr).with_locations(locations, **options)
        return list(reader)[0].get_data_with_locations()

    def candidates(self, qlat, qlon, max_km):
        """All grid points within max_km, nearest first (lowest index on ties): (index, distance)."""
        found = []
        span = max_km / 111.0 + 0.6
        for i, (la, lo) in enumerate(zip(self.lat, self.lon)):
            if abs(la - qlat) > span or abs((lo - qlon + 180) % 360 - 180) > span / max(
                0.05, math.cos(math.radians(qlat))
            ):
                continue
            d = eccodes_distance(qlat, qlon, la, lo, self.radius)
            if d <= max_km:
                found.append((d, i))
        return [(i, d) for d, i in sorted(found)]


@pytest.fixture(scope="module", params=[0, 1])
def grid(request, tmp_path_factory):
    return Grid(tmp_path_factory.mktemp("masked"), request.param)


@pytest.fixture(scope="module")
def locations():
    """Stations inside the box (-13..45, 30..72) plus some outside, which both formats drop."""
    rng = random.Random(11)
    lat = [rng.uniform(31, 71) for _ in range(60)] + [10.0, 80.0, 50.0]
    lon = [rng.uniform(-12, 44) for _ in range(60)] + [10.0, 10.0, 100.0]
    return pa.table(
        {"lat": lat, "lon": lon, "name": [f"s{i}" for i in range(len(lat))]}
    )


def _inside(table):
    return [
        i
        for i, (la, lo) in enumerate(
            zip(table["lat"].to_pylist(), table["lon"].to_pylist())
        )
        if 30 <= la <= 72 and -13 <= lo <= 45
    ]


def _same(a: pa.Table, b: pa.Table):
    """The columns of the two formats which both define (parameterId, modelNo and the dates differ)."""
    assert a.num_rows == b.num_rows
    for name in ("surrogate_key", "name", "rank"):
        if name in a.column_names or name in b.column_names:
            assert a[name].to_pylist() == b[name].to_pylist(), name
    for name in ("distance", "nearestlatitude", "nearestlongitude", "value"):
        for x, y in zip(a[name].to_pylist(), b[name].to_pylist()):
            assert (x is None and y is None) or (
                x is not None and y is not None and x == pytest.approx(y, abs=1e-6)
            ), name


# ---- the defaults are today's output --------------------------------------------------------------------------------


def test_defaults_keep_the_schema_and_rows(grid, locations):
    plain = grid.grib(locations)
    explicit = grid.grib(
        locations, nearest="cell", max_distance=None, neighbours=1, interpolate=None
    )
    assert plain.equals(explicit)
    assert plain.column_names[-4:] == [
        "distance",
        "nearestlatitude",
        "nearestlongitude",
        "value",
    ]
    assert "rank" not in plain.column_names
    assert plain.num_rows == len(_inside(locations))
    assert grid.zarr_table(locations).equals(grid.zarr_table(locations, nearest="cell"))
    # the nearest cell may be masked: a null value (at least one of the stations is on a masked cell)
    assert plain["value"].null_count > 0


# ---- nearest="valid" ------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("make", ["grib", "zarr_table"])
def test_valid_is_the_nearest_cell_with_a_value(grid, locations, make):
    table = getattr(grid, make)(locations, nearest="valid", max_distance=75)
    inside = _inside(locations)
    assert table.num_rows == len(inside)
    assert "rank" not in table.column_names
    assert table["name"].to_pylist() == [f"s{i}" for i in inside]
    plain = getattr(grid, make)(locations)
    fixed = 0
    for row, i in enumerate(inside):
        qlat, qlon = locations["lat"][i].as_py(), locations["lon"][i].as_py()
        want = next(
            (
                (j, d)
                for j, d in grid.candidates(qlat, qlon, 75.0)
                if not math.isnan(grid.values[j])
            ),
            None,
        )
        assert want is not None
        j, d = want
        assert table["value"][row].as_py() == pytest.approx(grid.values[j])
        assert table["distance"][row].as_py() == pytest.approx(d, abs=1e-6)
        assert (
            table["nearestlatitude"][row].as_py(),
            table["nearestlongitude"][row].as_py(),
        ) == (grid.lat[j], grid.lon[j])
        if plain["value"][row].as_py() is None:
            fixed += 1  # a masked nearest cell, which "valid" replaced
        else:
            assert plain["value"][row].as_py() == table["value"][row].as_py()
    assert fixed > 0


def test_valid_default_distance_is_75_km_and_a_small_one_gives_null_rows(
    grid, locations
):
    default = grid.grib(locations, nearest="valid")
    assert default.equals(grid.grib(locations, nearest="valid", max_distance=75.0))
    tight = grid.grib(locations, nearest="valid", max_distance=12.0)
    assert tight.num_rows == len(_inside(locations))
    nulls = 0
    for row, i in enumerate(_inside(locations)):
        qlat, qlon = locations["lat"][i].as_py(), locations["lon"][i].as_py()
        want = next(
            (
                (j, d)
                for j, d in grid.candidates(qlat, qlon, 12.0)
                if not math.isnan(grid.values[j])
            ),
            None,
        )
        if want is None:
            nulls += 1
            assert [
                tight[c][row].as_py()
                for c in ("distance", "nearestlatitude", "nearestlongitude", "value")
            ] == [None] * 4
            assert (
                tight["name"][row].as_py() == f"s{i}"
            )  # the row is still there, with its pass through columns
        else:
            assert tight["distance"][row].as_py() == pytest.approx(want[1], abs=1e-6)
    assert nulls > 0
    _same(tight, grid.zarr_table(locations, nearest="valid", max_distance=12.0))


def test_cell_with_max_distance_excludes_far_cells(grid, locations):
    plain = grid.grib(locations)
    tight = grid.grib(locations, max_distance=6.0)
    assert tight.num_rows == plain.num_rows
    excluded = 0
    for row in range(plain.num_rows):
        d = plain["distance"][row].as_py()
        if d <= 6.0:
            # the candidates come from the coordinates of the grid iterator: equal to ~1e-9 km, not always bit for bit
            assert tight["distance"][row].as_py() == pytest.approx(d, abs=1e-6)
            assert tight["value"][row].as_py() == plain["value"][row].as_py()
        else:
            excluded += 1
            assert (
                tight["distance"][row].as_py() is None
                and tight["value"][row].as_py() is None
            )
    assert excluded > 0
    _same(tight, grid.zarr_table(locations, max_distance=6.0))


# ---- neighbours -----------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("valid", [False, True])
def test_neighbours_ranks(grid, locations, valid):
    k = 4
    table = grid.grib(
        locations, nearest="valid" if valid else "cell", max_distance=60, neighbours=k
    )
    assert (
        table.column_names[-1] == "rank"
        and table.schema.field("rank").type == pa.int32()
    )
    inside = _inside(locations)
    names = table["name"].to_pylist()
    ranks = table["rank"].to_pylist()
    row = 0
    for i in inside:
        qlat, qlon = locations["lat"][i].as_py(), locations["lon"][i].as_py()
        cand = grid.candidates(qlat, qlon, 60.0)
        if valid:
            cand = [c for c in cand if not math.isnan(grid.values[c[0]])]
        cand = cand[:k]
        assert len(cand) == k
        for rank, (j, d) in enumerate(cand, 1):
            assert (names[row], ranks[row]) == (f"s{i}", rank)
            assert table["distance"][row].as_py() == pytest.approx(d, abs=1e-6)
            assert (
                table["nearestlatitude"][row].as_py(),
                table["nearestlongitude"][row].as_py(),
            ) == (grid.lat[j], grid.lon[j])
            want = grid.values[j]
            got = table["value"][row].as_py()
            assert got is None if math.isnan(want) else got == pytest.approx(want)
            row += 1
    assert row == table.num_rows
    assert (table["value"].null_count > 0) == (not valid)
    _same(
        table,
        grid.zarr_table(
            locations,
            nearest="valid" if valid else "cell",
            max_distance=60,
            neighbours=k,
        ),
    )


def test_neighbours_one_row_per_neighbour_within_the_distance(grid):
    # a station in the corner of the grid has fewer than k cells within a small distance, and none within 1 km
    here = pa.table({"lat": [30.1, 30.1], "lon": [-12.9, 44.9], "name": ["a", "b"]})
    table = grid.grib(here, neighbours=6, max_distance=20.0)
    counts = {n: table["name"].to_pylist().count(n) for n in ("a", "b")}
    for name, (qlat, qlon) in {"a": (30.1, -12.9), "b": (30.1, 44.9)}.items():
        assert counts[name] == min(6, len(grid.candidates(qlat, qlon, 20.0)))
    none = grid.grib(here, neighbours=3, max_distance=1.0)
    for name in ("a", "b"):
        rows = [r for r, n in enumerate(none["name"].to_pylist()) if n == name]
        assert len(rows) == max(
            1,
            min(
                3,
                len(
                    grid.candidates(*{"a": (30.1, -12.9), "b": (30.1, 44.9)}[name], 1.0)
                ),
            ),
        )
    _same(table, grid.zarr_table(here, neighbours=6, max_distance=20.0))


# ---- interpolate="idw" ----------------------------------------------------------------------------------------------


def _idw(grid, qlat, qlon, k, max_km, valid):
    cand = grid.candidates(qlat, qlon, max_km)
    if valid:
        cand = [c for c in cand if not math.isnan(grid.values[c[0]])]
    used = [(j, d) for j, d in cand[:k] if not math.isnan(grid.values[j])]
    if not used:
        # all the neighbours taken are masked: a masked point at the nearest of them (None: no neighbour)
        return (cand[0], None) if cand[:k] else None
    for j, d in used:
        if d == 0.0:
            return used[0], grid.values[j]
    weights = [1.0 / (d * d) for _, d in used]
    return used[0], sum(w * grid.values[j] for w, (j, _) in zip(weights, used)) / sum(
        weights
    )


@pytest.mark.parametrize("valid", [False, True])
def test_idw_against_hand_computation(grid, locations, valid):
    options = dict(
        nearest="valid" if valid else "cell",
        max_distance=80,
        neighbours=4,
        interpolate="idw",
    )
    table = grid.grib(locations, **options)
    assert "rank" not in table.column_names
    inside = _inside(locations)
    assert table.num_rows == len(inside)
    for row, i in enumerate(inside):
        qlat, qlon = locations["lat"][i].as_py(), locations["lon"][i].as_py()
        want = _idw(grid, qlat, qlon, 4, 80.0, valid)
        if want is None:  # no neighbour within max_distance
            assert [
                table[c][row].as_py()
                for c in ("distance", "nearestlatitude", "nearestlongitude", "value")
            ] == [None] * 4
            continue
        (j, d), value = want
        if value is None:  # all four neighbours are masked: null at the nearest
            assert table["value"][row].as_py() is None
        else:
            assert table["value"][row].as_py() == pytest.approx(value, rel=1e-6)
        assert table["distance"][row].as_py() == pytest.approx(d, abs=1e-6)
        assert (
            table["nearestlatitude"][row].as_py(),
            table["nearestlongitude"][row].as_py(),
        ) == (grid.lat[j], grid.lon[j])
    _same(table, grid.zarr_table(locations, **options))


def test_idw_exact_hit_and_no_neighbour(grid):
    j = next(
        j
        for j, v in enumerate(grid.values)
        if not math.isnan(v) and 40 < grid.lat[j] < 60
    )
    here = pa.table({"lat": [grid.lat[j]], "lon": [grid.lon[j]]})
    for table in (
        grid.grib(here, neighbours=4, interpolate="idw"),
        grid.zarr_table(here, neighbours=4, interpolate="idw"),
    ):
        assert table["value"][0].as_py() == grid.values[j]
        assert table["distance"][0].as_py() == 0.0
    # nothing within 1 km of a point between cells: a null row
    between = pa.table({"lat": [grid.lat[j] + 0.125], "lon": [grid.lon[j] + 0.125]})
    for table in (
        grid.grib(between, neighbours=4, interpolate="idw", max_distance=1.0),
        grid.zarr_table(between, neighbours=4, interpolate="idw", max_distance=1.0),
    ):
        assert (
            table.num_rows == 1
            and table["value"][0].as_py() is None
            and table["distance"][0].as_py() is None
        )


def test_small_masked_zarr_field_by_hand(tmp_path):
    """3 x 3 degrees, the corner (0, 0) is land (NaN); one station at (0.4, 0.4)."""
    nan = math.nan
    values = [nan, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0]
    root = _write_zarr(
        tmp_path / "tiny.zarr", [0.0, 1.0, 2.0], [0.0, 1.0, 2.0], values, 6371229.0
    )
    here = pa.table({"lat": [0.4], "lon": [0.4]})

    def d(lat, lon):
        return eccodes_distance(0.4, 0.4, lat, lon)

    def run(**options):
        return list(ZarrReader(root).with_locations(here, **options))[
            0
        ].get_data_with_locations()

    assert run()["value"][0].as_py() is None  # the nearest cell, (0, 0), is land
    valid = run(nearest="valid", max_distance=200)
    closer = (0.0, 1.0, 2.0) if d(0.0, 1.0) < d(1.0, 0.0) else (1.0, 0.0, 4.0)
    assert (
        valid["nearestlatitude"][0].as_py(),
        valid["nearestlongitude"][0].as_py(),
        valid["value"][0].as_py(),
    ) == closer
    assert valid["distance"][0].as_py() == pytest.approx(min(d(0.0, 1.0), d(1.0, 0.0)))
    # four neighbours: (0, 0) land, (0, 1) = 2, (1, 0) = 4, (1, 1) = 5; the land cell does not take part
    idw = run(neighbours=4, interpolate="idw", max_distance=200)
    w = [1.0 / d(0.0, 1.0) ** 2, 1.0 / d(1.0, 0.0) ** 2, 1.0 / d(1.0, 1.0) ** 2]
    assert idw["value"][0].as_py() == pytest.approx(
        (w[0] * 2.0 + w[1] * 4.0 + w[2] * 5.0) / sum(w), rel=1e-12
    )
    ranked = run(neighbours=4, max_distance=200)
    assert ranked["rank"].to_pylist() == [1, 2, 3, 4]
    assert (
        ranked["value"].to_pylist()[0] is None
    )  # rank 1 is the land cell: a masked neighbour is a null value
    assert sorted(v for v in ranked["value"].to_pylist() if v is not None) == [
        2.0,
        4.0,
        5.0,
    ]
    assert ranked["distance"].to_pylist() == sorted(ranked["distance"].to_pylist())


# ---- validation -----------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "options",
    [
        {"nearest": "land"},
        {"neighbours": 0},
        {"neighbours": 2.5},
        {"neighbours": True},
        {"max_distance": 0},
        {"max_distance": -3.0},
        {"interpolate": "linear"},
        {"interpolate": "idw"},  # needs neighbours >= 2
    ],
)
def test_invalid_options(options):
    with pytest.raises(ValueError):
        GribReader(str(GRIB)).with_locations(
            pa.table({"lat": [50.0], "lon": [10.0]}), **options
        )


# ---- many threads, the cache and Zarr partial reads -----------------------------------------------------------------


def test_grib_rows_follow_each_field_and_are_stable_across_threads(locations):
    reader = GribReader(str(GRIB)).with_locations(
        locations, nearest="valid", max_distance=75, neighbours=3
    )
    serial = reader.to_table(max_workers=1)
    again = (
        GribReader(str(GRIB))
        .with_locations(locations, nearest="valid", max_distance=75, neighbours=3)
        .to_table(max_workers=4)
    )
    assert serial.equals(again)
    assert serial["value"].null_count == 0


def test_reconfiguring_with_locations_resets_the_options(locations):
    reader = GribReader(str(GRIB)).with_locations(locations, neighbours=3)
    assert "rank" in reader.to_table(max_workers=1).column_names
    reader.with_locations(locations)
    assert "rank" not in reader.to_table(max_workers=1).column_names


def test_zarr_candidates_are_read_by_the_partial_planner():
    """extract_points fetches the candidates' blocks only: fewer bytes than the chunk, the same table as the iteration."""
    sizes = {
        p: p.stat().st_size
        for p in (
            Path(__file__).resolve().parent
            / "data"
            / "zarr"
            / "stores"
            / "era5_blocks_v2.zarr"
        ).rglob("*")
        if p.is_file()
    }
    chunk = next(
        s
        for p, s in sizes.items()
        if p.parent.name == "temperature" and p.name == "0.0.0.0"
    )
    reader = open_store("era5_blocks_v2")
    var = reader._vars[1]
    when, level = var.coords[0].value(0), reader._level_values(var)[0]
    options = dict(nearest="valid", max_distance=1500.0, neighbours=4)
    reader.store.stats.reset()
    table = reader.extract_points(
        one_point(), variables="temperature", valid_time=when, level=level, **options
    )
    stats = reader.store.stats
    assert table.num_rows == 4 and table["rank"].to_pylist() == [1, 2, 3, 4]
    assert stats.bytes < chunk / 2, (stats.bytes, chunk)
    # the same rows as the ordinary iteration, which reads whole chunks
    ref = open_store("era5_blocks_v2", partial_threshold=0)
    whole = (
        ref.with_locations(one_point(), **options)
        .where(variable="temperature", valid_time=when, level=level)
        .to_table(max_workers=1)
    )
    assert table.select(
        ["distance", "nearestlatitude", "nearestlongitude", "value", "rank"]
    ).equals(
        whole.select(
            ["distance", "nearestlatitude", "nearestlongitude", "value", "rank"]
        )
    )
