"""``with_locations(local_time=True)`` on GRIB and Zarr: the ``timezone`` and ``local_datetime`` columns appended to the
location results.

Expected zones and local times come from the IANA database through ``zoneinfo``, not from the code under test. The GRIB
fixture is ``tests/ecmwfaifs0h.grib`` (global 0.25 degree grid, valid 2024-03-17 18:00 UTC). The Zarr store is a global
1 degree grid written at test time (the helper of ``test_location_options``) with a scalar ``time`` (2024-07-01 12:00 UTC),
so its rows are in summer time, while the GRIB rows are in winter time.
"""

import datetime
import sys
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
import pytest
from test_location_options import _write_zarr

from gribtoarrow import GribReader, ZarrReader, _core

pytest.importorskip("tzfpy")

pytestmark = pytest.mark.skipif(
    not hasattr(_core, "ZarrArray"), reason="built without Zarr support"
)

GRIB = Path(__file__).resolve().parent / "ecmwfaifs0h.grib"

STATIONS = {
    "London": (51.5054, 0.0235, "Europe/London"),
    "New York": (40.7128, -74.006, "America/New_York"),
    "Sydney": (-33.8688, 151.2093, "Australia/Sydney"),
}
LOCATIONS = pa.table(
    {
        "name": list(STATIONS),
        "lat": [lat for lat, _, _ in STATIONS.values()],
        "lon": [lon for _, lon, _ in STATIONS.values()],
    }
)
ZONE = {name: zone for name, (_, _, zone) in STATIONS.items()}


# ---- helpers -------------------------------------------------------------------------------------------------------


def expected_local(utc: datetime.datetime, zone: str) -> datetime.datetime:
    """The wall time of a naive UTC datetime in ``zone``, as a naive datetime."""
    return (
        utc.replace(tzinfo=datetime.timezone.utc)
        .astimezone(ZoneInfo(zone))
        .replace(tzinfo=None)
    )


def grib_table(locations=LOCATIONS, **options):
    reader = GribReader(str(GRIB)).with_locations(locations, **options)
    return list(reader)[0].get_data_with_locations()


@pytest.fixture(scope="module")
def zarr_store(tmp_path_factory):
    """A global 1 degree grid with the time 2024-07-01 12:00 UTC as a scalar ``time`` variable."""
    root = tmp_path_factory.mktemp("local_time") / "global.zarr"
    lat = [float(v) for v in range(-90, 91)]
    lon = [float(v) for v in range(-180, 180)]
    values = [la for la in lat for _ in lon]
    _write_zarr(root, lat, lon, values, 6371229.0)
    time_dir = root / "time"
    time_dir.mkdir()
    (time_dir / ".zarray").write_text(
        '{"shape": [], "chunks": [], "dtype": "<i8", "fill_value": 0, "order": "C", "filters": null, '
        '"compressor": null, "zarr_format": 2}'
    )
    (time_dir / ".zattrs").write_text(
        '{"units": "hours since 2024-07-01 12:00:00", "_ARRAY_DIMENSIONS": []}'
    )
    (time_dir / "0").write_bytes((0).to_bytes(8, "little", signed=True))
    return root


def zarr_table(store, locations=LOCATIONS, **options):
    reader = ZarrReader(store).with_locations(locations, **options)
    return list(reader)[0].get_data_with_locations()


@pytest.fixture(params=["grib", "zarr"])
def make(request, zarr_store):
    """A function (options) -> the location result of the first field, for either format."""
    if request.param == "grib":
        return lambda **options: grib_table(**options)
    return lambda **options: zarr_table(zarr_store, **options)


def assert_zones(table: pa.Table) -> None:
    """Every row has its location's zone, and its local_datetime is the row's datetime in that zone."""
    assert table.column_names[-2:] == ["timezone", "local_datetime"]
    assert table.schema.field("timezone").type == pa.string()
    assert table.schema.field("local_datetime").type == pa.timestamp("us")
    rows = table.to_pylist()
    assert rows
    for row in rows:
        zone = ZONE[row["name"]]
        assert row["timezone"] == zone, row
        assert row["local_datetime"] == expected_local(row["datetime"], zone), row


# ---- the zones and local times -------------------------------------------------------------------------------------


def test_each_station_has_its_zone_and_local_time(make):
    table = make(local_time=True)
    assert sorted(table["name"].to_pylist()) == sorted(STATIONS)
    assert_zones(table)


def test_the_columns_are_appended_last_and_the_rest_is_unchanged(make):
    plain = make()
    table = make(local_time=True)
    assert table.column_names == plain.column_names + ["timezone", "local_datetime"]
    for name in plain.column_names:
        assert table[name].equals(plain[name]), name


def test_grib_summer_and_winter_offsets_differ():
    """Sanity of the expected values: the GRIB rows are in March (New York on EDT, London on GMT)."""
    table = grib_table(local_time=True)
    row = {r["name"]: r for r in table.to_pylist()}
    assert row["London"]["local_datetime"] == row["London"]["datetime"]
    assert row["New York"]["local_datetime"] == row["New York"][
        "datetime"
    ] - datetime.timedelta(hours=4)
    assert row["Sydney"]["local_datetime"] == row["Sydney"][
        "datetime"
    ] + datetime.timedelta(hours=11)


# ---- neighbours, interpolation, null rows ----------------------------------------------------------------------------


def test_neighbours_rows_share_the_location_zone(make):
    table = make(neighbours=3, local_time=True)
    assert table.num_rows == 3 * len(STATIONS)
    assert table["rank"].to_pylist().count(1) == len(STATIONS)
    assert_zones(table)
    zones_by_station = {}
    for row in table.to_pylist():
        zones_by_station.setdefault(row["name"], set()).add(row["timezone"])
    assert zones_by_station == {name: {zone} for name, zone in ZONE.items()}


def test_idw_one_row_per_location_with_its_zone(make):
    table = make(neighbours=4, interpolate="idw", local_time=True)
    assert table.num_rows == len(STATIONS)
    assert "rank" not in table.column_names
    assert_zones(table)


def test_null_rows_keep_the_location_zone(make):
    """With max_distance no grid point is near enough: the location still has its row, with null values, and its
    zone and local time (which come from the location and the row's datetime, not from a grid point)."""
    table = make(max_distance=0.5, local_time=True)
    assert table.num_rows == len(STATIONS)
    assert all(v is None for v in table["value"].to_pylist())
    assert all(v is None for v in table["distance"].to_pylist())
    assert_zones(table)


# ---- defaults, reset, errors -----------------------------------------------------------------------------------------


def test_default_output_is_unchanged(make):
    plain = make()
    explicit = make(local_time=False)
    assert plain.equals(explicit)
    assert "timezone" not in plain.column_names
    assert "local_datetime" not in plain.column_names
    assert plain.column_names[-4:] == [
        "distance",
        "nearestlatitude",
        "nearestlongitude",
        "value",
    ]


def test_calling_with_locations_again_resets_the_option(zarr_store):
    plain_grib = grib_table()
    reader = GribReader(str(GRIB)).with_locations(LOCATIONS, local_time=True)
    reader.with_locations(LOCATIONS)
    assert list(reader)[0].get_data_with_locations().equals(plain_grib)

    plain_zarr = zarr_table(zarr_store)
    reader = ZarrReader(zarr_store).with_locations(LOCATIONS, local_time=True)
    reader.with_locations(LOCATIONS)
    assert list(reader)[0].get_data_with_locations().equals(plain_zarr)


def test_missing_tzfpy_raises_at_with_locations(monkeypatch):
    monkeypatch.setitem(sys.modules, "tzfpy", None)
    with pytest.raises(ImportError, match=r"gribtoarrow\[timezones\]"):
        GribReader(str(GRIB)).with_locations(LOCATIONS, local_time=True)
    # without the option nothing needs tzfpy
    GribReader(str(GRIB)).with_locations(LOCATIONS)


def test_local_time_must_be_a_bool():
    with pytest.raises(TypeError):
        GribReader(str(GRIB)).with_locations(LOCATIONS, local_time="yes")


def test_surrogate_keys_must_be_unique_for_local_time():
    table = LOCATIONS.append_column("surrogate_key", pa.array([0, 0, 1], pa.uint32()))
    with pytest.raises(ValueError, match="surrogate_key"):
        GribReader(str(GRIB)).with_locations(table, local_time=True)


# ---- extract_points --------------------------------------------------------------------------------------------------


def test_extract_points_matches_with_locations(zarr_store):
    expected = (
        ZarrReader(zarr_store).with_locations(LOCATIONS, local_time=True).to_table()
    )
    got = ZarrReader(zarr_store).extract_points(LOCATIONS, local_time=True)
    assert got.equals(expected)
    assert_zones(got)
