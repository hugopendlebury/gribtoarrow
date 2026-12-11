"""More tests of the grid and message metadata of a Parquet export (issue #43, phase 4), beyond ``test_table_metadata.py``.

What is new here: the radius conflict of ``lambert_mixed_regular.grib`` in every layout (what it costs, and that a
Lambert grid keeps its shape); exports rolled over many files, written by many workers, as a single file, partitioned
and normalized, with each file's entries checked against its own rows; mixed, malformed and unusable metadata; the
``names`` / ``longitudes`` settings; ``open_table`` / ``gribtoarrow.open``; the run and member of each field.
"""

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as pads
import pyarrow.parquet as pq
import pytest
from test_table_reader import locations_for, shape_for

import gribtoarrow
from gribtoarrow import GribReader, TableReader, open_table
from gribtoarrow._gridmeta import GRIDS_KEY, MESSAGES_KEY, table_key_of

HERE = Path(__file__).resolve().parent
LAMBERT = HERE / "lambert_small.grib2"
MEPS = HERE / "meps_weatherapi_sorlandet.grb"
MIXED = HERE / "lambert_mixed_regular.grib"
MULTI = HERE / "multi_version_multi_grids.grib"
NORWAY = HERE / "norway.grb"

DEFAULT_RADIUS = 6371.229
REGULAR_RADIUS = 6367.47  # the earth radius of the 10u messages of lambert_mixed_regular.grib (the others use 6371.229)


# ---------------------------------------------------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------------------------------------------------


def decoded(table: pa.Table) -> pa.Table:
    for i, field in enumerate(table.schema):
        if pa.types.is_dictionary(field.type):
            table = table.set_column(
                i, field.name, table.column(i).cast(field.type.value_type)
            )
    return table


def sorted_rows(table: pa.Table) -> pa.Table:
    """The rows sorted by every non-float column and then by the coordinates: the row order of a directory of files is
    not part of the result."""
    table = decoded(table)
    keys = [
        n
        for n in table.column_names
        if not pa.types.is_floating(table.schema.field(n).type)
    ]
    keys += [n for n in ("lat", "lon") if n in table.column_names and n not in keys]
    return table.sort_by([(name, "ascending") for name in keys])


def assert_same(expected: pa.Table, got: pa.Table, *, skip=()):
    """The same rows, columns and types; the distances agree to 1e-6 km, every other float exactly."""
    e, g = sorted_rows(expected), sorted_rows(got)
    assert e.schema.names == g.schema.names
    assert e.schema.types == g.schema.types
    assert e.num_rows == g.num_rows
    for name in e.column_names:
        if name in skip:
            continue
        if name == "distance":
            diff = pc.max(pc.abs(pc.subtract(e[name], g[name]))).as_py()
            assert diff is None or diff <= 1e-6, name
        else:
            assert e[name].equals(g[name]), name


def footer(name) -> dict:
    return pq.read_metadata(name).metadata or {}


def entries(name) -> list[dict]:
    raw = footer(name).get(GRIDS_KEY)
    return json.loads(raw) if raw is not None else []


def messages(name) -> dict:
    raw = footer(name).get(MESSAGES_KEY)
    return json.loads(raw) if raw is not None else {}


def export(source, target, **kwargs):
    return source.to_parquet(str(target), **kwargs)


#: the layouts and options of an export, as a name -> (sub path, options)
CONFIGS = {
    "long_rolled_workers": ("long", {"max_rows_per_file": 700, "max_workers": 4}),
    "single_file_workers": ("all.parquet", {"single_file": True, "max_workers": 4}),
    "partitioned_workers": ("out", {"partition_by": ["shortName"], "max_workers": 8}),
    "normalized_rolled_workers": (
        "out",
        {"layout": "normalized", "max_rows_per_file": 700, "max_workers": 4},
    ),
    "partitioned_normalized": (
        "out",
        {"layout": "normalized", "partition_by": ["shortName"], "max_workers": 4},
    ),
}


def check_footers(result, layout: str, source: str):
    """Every file's entries cover exactly the grids and messages of its own rows, and the files together cover every
    message of the GRIB file."""
    grib_messages = {m.get_grib_message_id() for m in GribReader(source)}
    seen: set[int] = set()
    for name in result.files:
        table = pq.read_table(name)
        md = footer(name)
        if layout == "normalized" and "/grid/" in name.replace("\\", "/"):
            (entry,) = entries(name)
            assert entry["grid_id"] == set(table.column("grid_id").to_pylist()).pop()
            assert entry["points"] == table.num_rows
            assert MESSAGES_KEY not in md
            continue
        if (
            layout == "normalized"
        ):  # values/: the entries are the grids (by id) of the rows
            ids = set(table.column("grid_id").to_pylist())
            assert {e["grid_id"] for e in entries(name)} == ids, name
            rows = set(table.column("message_id").to_pylist())
            assert {int(k) for k in messages(name)} == rows, name
            seen |= rows
            continue
        # long, single file, partitioned: each message is on one grid, its key is what the reader computes
        rows = set(table.column("message_id").to_pylist())
        keys = {}
        for mid in rows:
            sub = table.filter(pc.equal(table.column("message_id"), mid))
            keys[mid] = (table_key_of(sub), sub.num_rows)
        assert {e["key"] for e in entries(name)} == {k for k, _ in keys.values()}, name
        assert {int(k) for k in messages(name)} == rows, name
        for entry in entries(name):
            points = {n for k, n in keys.values() if k == entry["key"]}
            assert points == {entry["points"]}, name
        seen |= rows
    assert seen == grib_messages


def compare_with_grib(
    source: str, path: str, *, cells=("touched", "fraction"), skip=()
):
    """The TableReader of an export (at ``path``) gives GRIB's rows for locations and for shapes."""
    spec = shape_for(GribReader(source).to_table())
    locations = locations_for(GribReader(source).to_table(), n=100)
    expected = GribReader(source).with_locations(locations).to_table()
    assert_same(
        expected, TableReader(path).with_locations(locations).to_table(), skip=skip
    )
    for how in cells:
        expected = GribReader(source).with_shapes(spec, cells=how).to_table()
        assert expected.num_rows > 0
        assert_same(
            expected,
            TableReader(path).with_shapes(spec, cells=how).to_table(),
            skip=skip,
        )


# ---------------------------------------------------------------------------------------------------------------------
# 1. the radius conflict of lambert_mixed_regular.grib
# ---------------------------------------------------------------------------------------------------------------------


def lambert_locations():
    return locations_for(GribReader(str(MIXED)).to_table(), n=120)


@pytest.mark.parametrize("layout", ["long", "single_file", "normalized"])
@pytest.mark.parametrize("cells", ["touched", "fraction"])
def test_the_lambert_shape_survives_the_radius_conflict(tmp_path, layout, cells):
    """The two regular_ll grids of lambert_mixed_regular.grib share their coordinates and disagree on the radius, so
    their entries are dropped. The Lambert grid has its own key and one radius, so its entry (and its shape) is kept:
    ``cells=`` on the Lambert fields equals GRIB in every layout."""
    options = {
        "long": {},
        "single_file": {"single_file": True},
        "normalized": {"layout": "normalized"},
    }[layout]
    sub = "all.parquet" if layout == "single_file" else "out"
    result = export(GribReader(str(MIXED)), tmp_path / sub, **options)
    lambert = [
        g
        for g in TableReader(result.path)._all_grids()
        if g.info is not None and g.info.grid_type == "lambert"
    ]
    assert lambert and all(g.shape == (50, 60) for g in lambert)
    spec = shape_for(GribReader(str(MIXED)).to_table())
    expected = (
        GribReader(str(MIXED))
        .where(shortName="refc")
        .with_shapes(spec, cells=cells)
        .to_table()
    )
    got = (
        TableReader(result.path)
        .where(shortName="refc")
        .with_shapes(spec, cells=cells)
        .to_table()
    )
    assert expected.num_rows > 0
    assert_same(expected, got)


def test_the_radius_conflict_costs_only_the_regular_grid_radius(tmp_path):
    """The conflicting regular_ll entries are ignored: their messages get the default radius. GRIB uses 6367.47 for the
    10u messages, so their distances are scaled by the ratio of the radii. Lambert and tprate messages are exact. The
    ``radius=`` argument gives GRIB's distances (the README's advice)."""
    result = export(GribReader(str(MIXED)), tmp_path / "long")
    reader = TableReader(result.path)
    assert [
        g.info
        for g in reader._all_grids()
        if g.info is not None and g.info.grid_type == "regular_ll"
    ] == []
    locations = lambert_locations()
    grib = GribReader(str(MIXED)).with_locations(locations).to_table()
    default = TableReader(result.path).with_locations(locations).to_table()
    fixed = (
        TableReader(result.path, radius=REGULAR_RADIUS)
        .with_locations(locations)
        .to_table()
    )
    grib, default, fixed = sorted_rows(grib), sorted_rows(default), sorted_rows(fixed)
    tenu = pc.equal(grib.column("shortName"), "10u")
    exact = pc.invert(tenu)
    assert_same(grib.filter(exact), default.filter(exact))
    g10, d10 = grib.filter(tenu), default.filter(tenu)
    ratio = DEFAULT_RADIUS / REGULAR_RADIUS
    for g_dist, d_dist in zip(
        g10.column("distance").to_pylist(), d10.column("distance").to_pylist()
    ):
        assert d_dist == pytest.approx(g_dist * ratio, rel=1e-9)
    # radius= is one value for every grid: it gives the 10u rows GRIB's distances, and moves the other rows off GRIB's
    assert_same(g10, fixed.filter(tenu))
    assert not pc.all(
        pc.equal(
            grib.filter(exact).column("distance"),
            fixed.filter(exact).column("distance"),
        )
    ).as_py()


def test_a_conflicting_radius_on_a_curvilinear_grid_drops_its_shape(tmp_path):
    """Hand-made conflict on a Lambert grid (one file says another radius): the entry is ignored, the shape is gone and
    ``cells="touched"`` raises, and ``radius=`` does not bring the shape back (the README's advice to use ``radius=``
    covers only the radius). ``grid_shape=`` does, and gives GRIB's rows."""
    result = export(GribReader(str(LAMBERT)), tmp_path / "long", max_rows_per_file=1)
    name = result.files[
        0
    ]  # files 0 and 1 hold the same Lambert grid (the key of file 2 is another grid)
    assert entries(result.files[1])[0]["key"] == entries(name)[0]["key"]
    kept = footer(name)
    changed = json.loads(kept[GRIDS_KEY])
    for entry in changed:
        entry["radius_km"] = REGULAR_RADIUS
    pq.write_table(
        pq.read_table(name).replace_schema_metadata(
            {**kept, GRIDS_KEY: json.dumps(changed).encode()}
        ),
        name,
    )
    spec = shape_for(GribReader(str(LAMBERT)).to_table())
    expected = GribReader(str(LAMBERT)).with_shapes(spec, cells="touched").to_table()
    with pytest.raises(ValueError, match="grid_shape"):
        TableReader(result.path).with_shapes(spec, cells="touched").to_table()
    with pytest.raises(ValueError, match="grid_shape"):
        TableReader(result.path, radius=DEFAULT_RADIUS).with_shapes(
            spec, cells="touched"
        ).to_table()
    got = (
        TableReader(result.path, grid_shape=(50, 60))
        .with_shapes(spec, cells="touched")
        .to_table()
    )
    assert_same(expected, got)


# ---------------------------------------------------------------------------------------------------------------------
# 2. rolled, many workers, single file, partitioned and normalized
# ---------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("config", list(CONFIGS))
@pytest.mark.parametrize(
    "source", [LAMBERT, MEPS], ids=["lambert_small", "meps_sorlandet"]
)
def test_each_file_describes_its_own_rows_and_reads_like_grib(tmp_path, config, source):
    sub, options = CONFIGS[config]
    layout = "normalized" if "normalized" in config else "long"
    result = export(GribReader(str(source)), tmp_path / sub, **options)
    if "single_file" in config:
        assert len(result.files) == 1
    elif "rolled" in config:
        assert len(result.files) > 1
    check_footers(result, layout, str(source))
    if layout == "long" and "partitioned" in config:
        assert all(len(messages(name)) == 1 for name in result.files)
    compare_with_grib(str(source), result.path)


def test_a_rolled_export_has_no_file_without_its_messages(tmp_path):
    """Files rolled between messages: no file is empty, and the rows of the files are the rows of the GRIB file."""
    result = export(
        GribReader(str(MEPS)),
        tmp_path / "rolled",
        max_rows_per_file=5000,
        max_workers=4,
    )
    assert len(result.files) > 10
    counts = [pq.read_metadata(name).num_rows for name in result.files]
    assert all(n > 0 for n in counts) and sum(counts) == result.rows
    assert sum(len(messages(name)) for name in result.files) == result.messages == 268


# ---------------------------------------------------------------------------------------------------------------------
# 3. mixed, malformed and unusable metadata
# ---------------------------------------------------------------------------------------------------------------------


def stripped(name: Path, target: Path) -> str:
    target.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pq.read_table(name).replace_schema_metadata(None), str(target))
    return str(target)


def test_a_directory_mixing_an_old_and_a_new_export(tmp_path):
    """The first file of an export written before the metadata, the second one of this version: one directory."""
    result = export(GribReader(str(LAMBERT)), tmp_path / "new", max_rows_per_file=1)
    assert len(result.files) > 2
    mixed = tmp_path / "mixed"
    mixed.mkdir()
    old = Path(result.files[0])
    stripped(old, mixed / old.name)
    for name in result.files[1:]:
        new = Path(name)
        pq.write_table(
            pq.read_table(str(new)).replace_schema_metadata(footer(str(new))),
            str(mixed / new.name),
        )
    assert GRIDS_KEY not in footer(str(mixed / old.name))
    assert all(GRIDS_KEY in footer(str(mixed / Path(n).name)) for n in result.files[1:])
    # the old file's messages are read with the grid of the others: the shapes and locations are GRIB's
    expected = GribReader(str(LAMBERT)).to_table()
    assert TableReader(str(mixed)).to_table().num_rows == expected.num_rows
    compare_with_grib(str(LAMBERT), str(mixed), skip=("forecast_date", "modelNo"))


def test_malformed_metadata_in_one_file_is_ignored(tmp_path):
    result = export(GribReader(str(LAMBERT)), tmp_path / "long", max_rows_per_file=1)
    victim = Path(result.files[0])
    bad = {GRIDS_KEY: b'[{"key": ', MESSAGES_KEY: b"[1, 2]"}
    pq.write_table(pq.read_table(str(victim)).replace_schema_metadata(bad), str(victim))
    # the grid is still known from the other files: GRIB's shapes; the run and member of the victim file's message are
    # not known (no metadata for it: the valid time and null), as for an export without metadata
    compare_with_grib(str(LAMBERT), result.path, skip=("forecast_date", "modelNo"))
    rows = (
        TableReader(result.path)
        .with_locations(locations_for(GribReader(str(LAMBERT)).to_table(), n=20))
        .to_table()
    )
    assert rows.column("modelNo").null_count > 0


PATCHES = [
    # (name, the keys to change in every entry, whether the shape of the grid survives)
    ("ni-string", {"Ni": "60"}, False),  # a string is not a size: no shape
    ("ni-times-nj-not-points", {"Ni": 59}, False),  # Ni * Nj != points: no shape
    (
        "radius-string",
        {"radius_km": "6367"},
        True,
    ),  # not a number: the default radius, the shape is kept
    (
        "radius-negative",
        {"radius_km": -5.0},
        True,
    ),  # not a radius: the default radius, the shape is kept
    (
        "points-null-type-int",
        {"points": None, "gridType": 7},
        True,
    ),  # not used, the shape (Ni * Nj) is kept
]


def stripped_copy(result, target: Path) -> str:
    """The export without its key-value metadata: what an export of an earlier version holds."""
    target.mkdir(parents=True)
    for name in result.files:
        pq.write_table(
            pq.read_table(name).replace_schema_metadata(None),
            str(target / Path(name).name),
        )
    return str(target)


@pytest.mark.parametrize("name, patch, shape", PATCHES, ids=[p[0] for p in PATCHES])
def test_hand_edited_entries_that_are_not_usable(tmp_path, name, patch, shape):
    """Every entry is edited the same way: nothing crashes. An entry which cannot give the shape is ignored as an
    export without metadata would be (``cells="touched"`` raises, ``grid_shape=`` gives GRIB's rows, locations use the
    unstructured tolerance). An unusable radius is the default one; the shape of the others is kept."""
    result = export(GribReader(str(LAMBERT)), tmp_path / "long")
    spec = shape_for(GribReader(str(LAMBERT)).to_table())
    expected = GribReader(str(LAMBERT)).with_shapes(spec, cells="touched").to_table()
    locations = locations_for(GribReader(str(LAMBERT)).to_table(), n=60)
    for path in result.files:
        table = pq.read_table(path)
        edited = [{**entry, **patch} for entry in entries(path)]
        pq.write_table(
            table.replace_schema_metadata(
                {**footer(path), GRIDS_KEY: json.dumps(edited).encode()}
            ),
            path,
        )
    reader = TableReader(result.path)
    assert reader._all_grids() and all(g.size == 3000 for g in reader._all_grids())
    got = TableReader(result.path).with_locations(locations).to_table()
    if shape:
        assert_same(
            expected,
            TableReader(result.path).with_shapes(spec, cells="touched").to_table(),
        )
        clean = (
            TableReader(export(GribReader(str(LAMBERT)), tmp_path / "clean").path)
            .with_locations(locations)
            .to_table()
        )
        assert_same(clean, got)
    else:
        with pytest.raises(ValueError, match="grid_shape"):
            TableReader(result.path).with_shapes(spec, cells="touched").to_table()
        assert_same(
            expected,
            TableReader(result.path, grid_shape=(50, 60))
            .with_shapes(spec, cells="touched")
            .to_table(),
        )
        old = (
            TableReader(stripped_copy(result, tmp_path / "old"))
            .with_locations(locations)
            .to_table()
        )
        assert_same(old, got, skip=("forecast_date", "modelNo"))


def test_a_grid_shape_matching_no_grid_leaves_the_metadata_shape(tmp_path):
    """``grid_shape=`` of another size applies to no grid: the shape of the metadata is used, as without it."""
    result = export(GribReader(str(LAMBERT)), tmp_path / "long")
    spec = shape_for(GribReader(str(LAMBERT)).to_table())
    expected = GribReader(str(LAMBERT)).with_shapes(spec, cells="touched").to_table()
    got = (
        TableReader(result.path, grid_shape=(7, 7))
        .with_shapes(spec, cells="touched")
        .to_table()
    )
    assert_same(expected, got)
    # on a table without metadata the same grid_shape= does not apply either: the error stays
    with pytest.raises(ValueError, match="grid_shape"):
        TableReader(GribReader(str(LAMBERT)).to_table(), grid_shape=(7, 7)).with_shapes(
            spec, cells="touched"
        )


@pytest.mark.parametrize(
    "shape",
    [(233, 169), (169, 233), (3, 5)],
    ids=["transposed", "reversed", "wrong-size"],
)
def test_grid_shape_never_overrides_the_axes_of_a_regular_grid(tmp_path, shape):
    result = export(GribReader(str(MULTI)), tmp_path / "long")
    locations = locations_for(GribReader(str(MULTI)).to_table(), n=80)
    default = TableReader(result.path).with_locations(locations).to_table()
    got = (
        TableReader(result.path, grid_shape=shape).with_locations(locations).to_table()
    )
    assert_same(default, got)
    assert all(
        g.axes is not None
        for g in TableReader(result.path, grid_shape=shape)._all_grids()
    )


# ---------------------------------------------------------------------------------------------------------------------
# 4. open_table, gribtoarrow.open, names and longitudes
# ---------------------------------------------------------------------------------------------------------------------


def test_open_table_and_open_give_what_table_reader_gives(tmp_path):
    result = export(GribReader(str(LAMBERT)), tmp_path / "long")
    spec = shape_for(GribReader(str(LAMBERT)).to_table())
    expected = TableReader(result.path).with_shapes(spec, cells="fraction").to_table()
    by_open_table = (
        open_table(result.path).with_shapes(spec, cells="fraction").to_table()
    )
    reader = gribtoarrow.open(result.path)
    assert isinstance(reader, TableReader)
    by_open = reader.with_shapes(spec, cells="fraction").to_table()
    assert_same(expected, by_open_table)
    assert_same(expected, by_open)
    assert (
        open_table(result.path).table_metadata().grids.keys()
        == TableReader(result.path).table_metadata().grids.keys()
    )


@pytest.mark.parametrize("names", ["legacy", "v1"])
@pytest.mark.parametrize("longitudes", ["normalised", "file", "both"])
def test_the_names_and_longitudes_of_the_export_read_like_grib(
    tmp_path, names, longitudes
):
    """The grid key is computed from the columns as written, so an export with other names or longitudes still has its
    shapes: the results equal GRIB's under the same settings."""
    with gribtoarrow.settings(names=names, longitudes=longitudes):
        result = export(GribReader(str(LAMBERT)), tmp_path / "long")
        spec = shape_for(GribReader(str(LAMBERT)).to_table())
        expected = (
            GribReader(str(LAMBERT)).with_shapes(spec, cells="touched").to_table()
        )
        got = TableReader(result.path).with_shapes(spec, cells="touched").to_table()
    assert_same(expected, got)


# ---------------------------------------------------------------------------------------------------------------------
# 5. run and member
# ---------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "config",
    [
        "long_rolled_workers",
        "single_file_workers",
        "partitioned_workers",
        "normalized_rolled_workers",
    ],
)
def test_forecast_date_and_model_no_equal_grib_after_export(tmp_path, config):
    """The run (``forecast_date``) and the member (``modelNo``) of each field come from the export's metadata: the
    locations and the table give GRIB's columns, including those two, which are not columns of the export."""
    sub, options = CONFIGS[config]
    result = export(GribReader(str(MULTI)), tmp_path / sub, **options)
    locations = locations_for(GribReader(str(MULTI)).to_table(), n=80)
    # the distances are skipped: MULTI's two regular grids have conflicting radii (the documented limit), so the
    # 6367.47 km messages are measured with the default radius
    expected = GribReader(str(MULTI)).to_table()
    assert_same(expected, TableReader(result.path).to_table(), skip=("distance",))
    expected = GribReader(str(MULTI)).with_locations(locations).to_table()
    assert_same(
        expected,
        TableReader(result.path).with_locations(locations).to_table(),
        skip=("distance",),
    )
    assert {"forecast_date", "modelNo"} <= set(expected.column_names)


# ---------------------------------------------------------------------------------------------------------------------
# known limits (documented in the README): pinned so that a change of behaviour is seen
# ---------------------------------------------------------------------------------------------------------------------


def test_pq_read_table_does_not_carry_the_footer_so_pass_the_path(tmp_path):
    """``pq.read_table`` of a file or a directory has no ``gribtoarrow:`` metadata: a TableReader of that table gets no
    shape for a curvilinear grid (``cells="touched"`` raises), while the path or a dataset reads the footers."""
    result = export(GribReader(str(LAMBERT)), tmp_path / "long")
    assert footer(result.files[0]) and not [
        k
        for k in (pq.read_table(result.files[0]).schema.metadata or {})
        if b"gribtoarrow" in k
    ]
    assert not [
        k
        for k in (pq.read_table(result.path).schema.metadata or {})
        if b"gribtoarrow" in k
    ]
    spec = shape_for(GribReader(str(LAMBERT)).to_table())
    with pytest.raises(ValueError, match="grid_shape"):
        TableReader(pq.read_table(result.path)).with_shapes(
            spec, cells="touched"
        ).to_table()
    expected = GribReader(str(LAMBERT)).with_shapes(spec, cells="touched").to_table()
    assert_same(
        expected,
        TableReader(result.path).with_shapes(spec, cells="touched").to_table(),
        skip=("forecast_date", "modelNo"),
    )
    assert_same(
        expected,
        TableReader(pads.dataset(result.path, format="parquet"))
        .with_shapes(spec, cells="touched")
        .to_table(),
        skip=("forecast_date", "modelNo"),
    )


def test_where_on_the_run_or_member_of_metadata_only_values_raises(tmp_path):
    """``forecast_date`` and ``modelNo`` are not columns of the export: a ``where`` on them says so (not supported yet)."""
    result = export(GribReader(str(MULTI)), tmp_path / "long")
    with pytest.raises(ValueError, match="forecast_date"):
        TableReader(result.path).where(forecast_date="2026-12-01").to_table()
    with pytest.raises(ValueError, match="modelNo"):
        TableReader(result.path).where(modelNo=0).to_table()
