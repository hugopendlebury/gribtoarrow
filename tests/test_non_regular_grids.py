"""get_data_with_locations on grids which are not regular_ll (lambert, polar stereographic, rotated, reduced...).

Test files (see the generating notes in each test):
 - lambert_small.grib2: three 60x50 lambert messages (50 km spacing over the central US). The first two share a
   grid, the third has the same corners / size but different tangent latitudes (Latin1 / Latin2). The value of each
   point is its index times 1 / 2 / 3.
 - lambert_mixed_regular.grib: lambert and regular_ll (GRIB1 and GRIB2) messages interleaved.
 - other_grids_small.grib2: polar stereographic, reduced gaussian and rotated lat / lon eccodes samples.
"""
import math

import random

import polars as pl
import pytest

from gribtoarrow import GribException, GribReader

EARTH_RADIUS_KM = 6371.0

# Inside the lambert_small.grib2 domain, and well outside it
INSIDE = {"Kansas": (39.0, -98.0), "Denver": (39.74, -104.99), "Los Angeles": (34.05, -118.24), "Dallas": (32.78, -96.8)}
OUTSIDE = {"London": (51.5, -0.1), "Tokyo": (35.7, 139.7), "Sydney": (-33.9, 151.2), "North pole": (89.5, 10.0),
           "Mexico City": (19.4, -99.1)}


def _locations(places):
    names = list(places)
    return pl.DataFrame({
        "name": names,
        "lat": [places[n][0] for n in names],
        "lon": [places[n][1] for n in names],
    }).to_arrow()


def _norm_lon(lon):
    return (lon + 180.0) % 360.0 - 180.0


def _brute_force(message, lat, lon):
    """(value, nearest lat, nearest lon (-180..180), distance km) of the nearest grid point (haversine)."""
    ref = pl.from_arrow(message.get_data()).select(
        pl.col("Latitudes").alias("glat"),
        _norm_lon(pl.col("Longitudes")).alias("glon"),
        pl.col("Values").alias("gval"),
    )
    p1 = math.radians(lat)
    a = (
        ((pl.col("glat").radians() - p1) / 2).sin() ** 2
        + math.cos(p1) * pl.col("glat").radians().cos() * (((pl.col("glon") - lon).radians()) / 2).sin() ** 2
    )
    best = ref.with_columns((2 * EARTH_RADIUS_KM * a.sqrt().arcsin()).alias("d")).sort("d").head(1).row(0, named=True)
    return best["gval"], best["glat"], best["glon"], best["d"]


def _check_rows(message, df, places, expected_names):
    assert sorted(df["name"].to_list()) == sorted(expected_names)
    for row in df.iter_rows(named=True):
        lat, lon = places[row["name"]]
        value, nlat, nlon, dist = _brute_force(message, lat, lon)
        assert math.isclose(row["value"], value, rel_tol=1e-6, abs_tol=1e-6), row
        assert math.isclose(row["nearestlatitude"], nlat, abs_tol=1e-4), row
        assert math.isclose(_norm_lon(row["nearestlongitude"]), nlon, abs_tol=1e-4), row
        assert abs(row["distance"] - dist) < 0.5, (row, dist)
        # the nearest point of a point inside the grid is within half a cell diagonal (50 km spacing)
        assert row["distance"] <= 0.75 * math.hypot(50.0, 50.0)


class TestLambert:

    path = "lambert_small.grib2"

    def test_in_domain_only_with_filtering(self, resource):
        places = {**INSIDE, **OUTSIDE}
        reader = GribReader(str(resource / self.path)).with_locations(_locations(places))
        count = 0
        for message in reader:
            df = pl.from_arrow(message.get_data_with_locations())
            # Mexico City is ~2000 km south of the domain's southern edge, so every OUTSIDE place is dropped
            _check_rows(message, df, places, list(INSIDE))
            count += 1
        assert count == 3

    def test_values_follow_the_nearest_index(self, resource):
        # Values are index * 1 and 2 on the same grid, so the second message's values are double the first's
        places = dict(INSIDE)
        reader = GribReader(str(resource / self.path)).with_locations(_locations(places))
        frames = [pl.from_arrow(m.get_data_with_locations()).sort("name") for m in reader]
        v1, v2 = (f["value"].to_list() for f in frames[:2])
        assert all(math.isclose(b, 2 * a, abs_tol=1e-3) for a, b in zip(v1, v2))

    def test_filtering_disabled_in_domain_matches_filtering_enabled(self, resource):
        places = dict(INSIDE)
        locations = _locations(places)
        on = [pl.from_arrow(m.get_data_with_locations()) for m in GribReader(str(resource / self.path)).with_locations(locations)]
        off_reader = GribReader(str(resource / self.path)).with_locations(locations).with_enabled_station_filtering(False)
        off = [pl.from_arrow(m.get_data_with_locations()) for m in off_reader]
        assert len(on) == len(off) == 3
        for a, b in zip(on, off):
            assert a.equals(b)

    def test_filtering_disabled_out_of_domain_raises(self, resource):
        # eccodes returns the nearest point however far away it is, which would be garbage here
        places = {**INSIDE, "London": OUTSIDE["London"]}
        reader = GribReader(str(resource / self.path)).with_locations(_locations(places)).with_enabled_station_filtering(False)
        with pytest.raises(GribException, match="outside the grid"):
            for message in reader:
                message.get_data_with_locations()

    def test_all_locations_outside(self, resource):
        reader = GribReader(str(resource / self.path)).with_locations(_locations(OUTSIDE))
        for message in reader:
            assert message.get_data_with_locations().num_rows == 0

    def test_invalid_coordinates_are_dropped(self, resource):
        table = pl.DataFrame({"lat": [39.0, None, 120.0, float("nan")], "lon": [-98.0, -98.0, -98.0, -98.0]}).to_arrow()
        reader = GribReader(str(resource / self.path)).with_locations(table)
        for message in reader:
            df = pl.from_arrow(message.get_data_with_locations())
            assert df["surrogate_key"].to_list() == [0]

    def test_latitude_out_of_range_raises_on_request(self, resource):
        table = pl.DataFrame({"lat": [39.0, 120.0], "lon": [-98.0, -98.0]}).to_arrow()
        with pytest.raises(ValueError, match="column 'lat'.*outside"):
            GribReader(str(resource / self.path)).with_locations(table, invalid_lat="raise")

    def test_cache_is_reused_across_messages_of_a_grid(self, resource):
        reader = GribReader(str(resource / self.path)).with_locations(_locations(INSIDE))
        keys = []
        for message in reader:
            message.get_data_with_locations()
            keys.append(len(reader._passthrough))
        # messages 1 and 2 share a grid, message 3 only differs by Latin1 / Latin2 (corners, size and spacing are
        # all the same) so it must not re-use the first grid's cache entry
        assert keys == [1, 1, 2]

    def test_second_message_reuses_the_nearest_search(self, resource):
        # The nearest search is done once per grid: the second message of the same grid must hit the cache.
        # (Checked through the cache rather than timings: with the k-d tree the first search takes ~2 ms, too
        # short for a timing comparison to be reliable on CI runners.)
        rng = random.Random(1)
        n = 2000
        table = pl.DataFrame({"lat": [rng.uniform(25, 45) for _ in range(n)],
                              "lon": [rng.uniform(-120, -95) for _ in range(n)]}).to_arrow()
        reader = GribReader(str(resource / self.path)).with_locations(table)
        messages = iter(reader)
        assert reader._core.locationCacheSize() == 0
        a = next(messages).get_data_with_locations()
        assert reader._core.locationCacheSize() == 1
        b = next(messages).get_data_with_locations()
        assert reader._core.locationCacheSize() == 1
        assert a.num_rows == b.num_rows > 0
        assert a["surrogate_key"].equals(b["surrogate_key"])
        assert a["nearestlatitude"].equals(b["nearestlatitude"])
        assert a["nearestlongitude"].equals(b["nearestlongitude"])


class TestMixedFile:

    def test_each_message_returns_only_its_own_in_domain_locations(self, resource):
        path = str(resource / "lambert_mixed_regular.grib")
        # Kansas and Houston (lambert and the US regular_ll grid), San Francisco (US regular_ll grid only),
        # Canary Wharf and Manchester (Europe regular_ll grid only)
        places = {
            "Kansas": (39.0, -98.0),
            "Houston": (29.99, -95.34),
            "San Francisco": (37.77, -122.41),
            "Canary Wharf": (51.5054, -0.027176),
            "Manchester": (53.4808, -2.2426),
        }
        reader = GribReader(path).with_locations(_locations(places))
        seen = []
        for message in reader:
            df = pl.from_arrow(message.get_data_with_locations())
            names = df["name"].to_list()
            lat_first = message.get_latitude_of_first_point()
            if message.get_grid_definition_template_number() == 30:  # lambert
                expected = ["Kansas", "Houston", "San Francisco"]
                seen.append("lambert")
            elif lat_first > 60:
                expected = ["Canary Wharf", "Manchester"]
                seen.append("europe")
            else:
                expected = ["Kansas", "Houston", "San Francisco"]
                seen.append("us")
            _check_rows_loose(message, df, places, expected)
            assert sorted(names) == sorted(expected)
        assert seen == ["lambert", "europe", "us", "lambert", "europe", "us", "lambert"]


def _check_rows_loose(message, df, places, expected):
    assert sorted(df["name"].to_list()) == sorted(expected)
    for row in df.iter_rows(named=True):
        lat, lon = places[row["name"]]
        value, nlat, nlon, dist = _brute_force(message, lat, lon)
        assert math.isclose(row["nearestlatitude"], nlat, abs_tol=1e-4)
        assert math.isclose(_norm_lon(row["nearestlongitude"]), nlon, abs_tol=1e-4)
        assert abs(row["distance"] - dist) < 0.5


class TestOtherGridTypes:

    path = "other_grids_small.grib2"

    @staticmethod
    def _grid_points(path, index):
        for i, message in enumerate(GribReader(path)):
            if i == index:
                return pl.from_arrow(message.get_data())

    @pytest.mark.parametrize("index,grid_type", [(0, "polar_stereographic"), (1, "reduced_gg"), (2, "rotated_ll")])
    def test_grid_points_are_inside_and_far_points_are_not(self, resource, index, grid_type):
        path = str(resource / self.path)
        grid = self._grid_points(path, index)
        # exact grid points (sampled across the grid) are always inside the grid
        picks = grid.gather_every(max(1, grid.height // 25))
        places = {f"p{i}": (la, _norm_lon(lo))
                  for i, (la, lo) in enumerate(zip(picks["Latitudes"], picks["Longitudes"]))}
        locations = _locations(places)
        message = None
        for i, message in enumerate(GribReader(path).with_locations(locations)):
            if i != index:
                continue
            # (the reference is taken first: for a rotated grid eccodes changes the coordinates it reports for
            # a message once a nearest search has been done on its handle)
            expected = {name: _brute_force(message, *places[name]) for name in places}
            df = pl.from_arrow(message.get_data_with_locations())
            if grid_type == "rotated_ll":
                # eccodes reports a few grid points on the edge of a rotated grid as "out of the grid area"
                assert set(df["name"].to_list()) <= set(places)
                assert df.height >= 0.7 * len(places)
            else:
                assert sorted(df["name"].to_list()) == sorted(places)
            assert df["distance"].max() < 1.0
            for row in df.iter_rows(named=True):
                value, nlat, nlon, dist = expected[row["name"]]
                assert math.isclose(row["nearestlatitude"], nlat, abs_tol=1e-4), row
                assert abs(row["distance"] - dist) < 0.5, row
            break
        assert message is not None

    def test_polar_and_rotated_drop_far_locations(self, resource):
        # The polar stereographic and rotated samples cover a small area: the antipodes of its points are outside
        path = str(resource / self.path)
        for index in (0, 2):
            grid = self._grid_points(path, index)
            # a point in the middle of the grid, away from the edges eccodes can be fussy about
            lat0, lon0 = grid["Latitudes"][grid.height // 2 + 3], grid["Longitudes"][grid.height // 2 + 3]
            far = {"antipode": (-lat0, _norm_lon(lon0 + 180.0))}
            places = {"near": (lat0, _norm_lon(lon0)), **far}
            for i, message in enumerate(GribReader(path).with_locations(_locations(places))):
                if i == index:
                    df = pl.from_arrow(message.get_data_with_locations())
                    assert df["name"].to_list() == ["near"]
                    break
            reader = GribReader(path).with_locations(_locations(places)).with_enabled_station_filtering(False)
            with pytest.raises(GribException, match="outside the grid"):
                for i, message in enumerate(reader):
                    if i == index:
                        message.get_data_with_locations()

    def test_reduced_gaussian_is_global(self, resource):
        path = str(resource / self.path)
        rng = random.Random(3)
        n = 300
        lats = [rng.uniform(-89.9, 89.9) for _ in range(n)]
        lons = [rng.uniform(-180, 180) for _ in range(n)]
        table = pl.DataFrame({"lat": lats, "lon": lons}).to_arrow()
        for filtering in (True, False):
            reader = GribReader(path).with_locations(table).with_enabled_station_filtering(filtering)
            for i, message in enumerate(reader):
                if i == 1:
                    df = pl.from_arrow(message.get_data_with_locations())
                    assert df.height == n
                    assert df["distance"].max() < 250.0  # n32 is ~2.8 degrees
                    break
