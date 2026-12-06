import math

import polars as pl

class TestLocations:

    def __getLocations(self):
        # Locations are Canary Wharf and Manchester
        return pl.DataFrame(
            {"lat": [51.5054, 53.4808], "lon": [-0.027176, 2.2426]}
        ).to_arrow()

    def test_default_fields_present(self, resource):
        from gribtoarrow import GribReader
    
        locations = self.__getLocations()

        reader = GribReader(
            str(resource) + "/gep01.t00z.pgrb2a.0p50.f003"
        ).with_locations(locations)

        df = pl.concat(
            pl.from_arrow(message.get_data_with_locations()) for message in reader
        )

        assert 'parameterId' in df.columns
        assert 'modelNo' in df.columns
        assert 'lat' in df.columns
        assert 'lon' in df.columns
        assert 'surrogate_key' in df.columns
        assert 'distance' in df.columns
        assert 'nearestlatitude' in df.columns
        assert 'nearestlongitude' in df.columns
        assert 'value' in df.columns
        assert 'datetime' in df.columns
        assert 'forecast_date' in df.columns



    def test_find_nearest(self, resource):
        from gribtoarrow import GribReader

        raw_reader = GribReader(str(resource) + "/gep01.t00z.pgrb2a.0p50.f003")
        # Call get_data on reader class without setting any location based data
        df = pl.concat(pl.from_arrow(message.get_data()) for message in raw_reader)

        # With 85 messages and 259920 points per message size should be 22093200
        assert len(df) == 22093200
  
        locations = self.__getLocations()

        reader = GribReader(
            str(resource) + "/gep01.t00z.pgrb2a.0p50.f003"
        ).with_locations(locations)

        df = pl.concat(
            pl.from_arrow(message.get_data_with_locations()) for message in reader
        )

        # The underlying Grib has 85 messages so we expect 170 rows

        assert len(df) == 170

    def test_passthrough_columns(self, resource):
        #Any fields added to the location metadata lookup should be passed through after find nearest is performed
        from gribtoarrow import GribReader

        locations = pl.DataFrame(
            {"lat": [51.5054, 53.4808], 
             "lon": [-0.027176, 2.2426],
             "name": ["Canary Wharf", "Manchester"],
             "awesome_factor": ["Dull", "Buzzing"],
             "beer" : ["London Pride", "Boddingtons"],
             "band" : ["blur", "oasis"]}
        ).to_arrow()

        reader = GribReader(
            str(resource) + "/gep01.t00z.pgrb2a.0p50.f003"
        ).with_locations(locations)

        df : pl.DataFrame = pl.concat(
            pl.from_arrow(message.get_data_with_locations()) for message in reader
        )

        # The underlying Grib has 85 messages so we expect 170 rows
        assert len(df) == 170
        columns =  set(df.columns)
        print(f"YO I got the following columns {columns}")
        assert 'lat' in columns        
        assert 'lon' in columns
        assert 'surrogate_key' in columns
        assert 'name' in columns
        assert 'awesome_factor' in columns
        assert 'beer' in columns
        manc = df.filter(pl.col('name')=='Manchester').select(['lat','lon','name','awesome_factor','beer','band']).unique()
        assert all('Buzzing' == field for field in manc['awesome_factor'])
        assert all('Boddingtons' == field for field in manc['beer'])
        assert all('oasis' == field for field in manc['band'])

    @staticmethod
    def _norm_lon(lon):
        return (lon + 180.0) % 360.0 - 180.0

    def _reference(self, message, locations):
        """Brute force haversine nearest point for each location inside the message's grid.

        Returns {location row: (value, lat, lon, distance_km)}.
        """
        ref = pl.from_arrow(message.get_data()).select(
            pl.col("Latitudes").alias("glat"),
            self._norm_lon(pl.col("Longitudes")).alias("glon"),
            pl.col("Values").alias("gval"),
        )
        lat_min, lat_max = ref["glat"].min(), ref["glat"].max()
        lon_min, lon_max = ref["glon"].min(), ref["glon"].max()
        is_global = (lon_max - lon_min) > 358.0
        out = {}
        for k, (lat, lon) in enumerate(zip(locations["lat"].to_pylist(), locations["lon"].to_pylist())):
            lon = self._norm_lon(lon)
            lon_ok = is_global or lon_min <= lon <= lon_max
            if not (lat_min <= lat <= lat_max and lon_ok):
                continue
            p1 = math.radians(lat)
            a = (
                ((pl.col("glat").radians() - p1) / 2).sin() ** 2
                + math.cos(p1) * pl.col("glat").radians().cos()
                * (((pl.col("glon") - lon).radians()) / 2).sin() ** 2
            )
            best = (
                ref.with_columns((2 * 6371.0 * a.sqrt().arcsin()).alias("d"))
                .sort("d").head(1).row(0, named=True)
            )
            out[k] = (best["gval"], best["glat"], best["glon"], best["d"])
        return out

    def _check_against_reference(self, message, locations, expected_keys, max_km=20):
        ref = self._reference(message, locations)
        assert set(ref) == set(expected_keys), (message.getMessageId() if hasattr(message, "getMessageId") else "", ref.keys())
        table = message.get_data_with_locations()
        df = pl.from_arrow(table)
        assert sorted(df["surrogate_key"].to_list()) == sorted(expected_keys)
        missing = message.getMissingValue() if hasattr(message, "getMissingValue") else None
        for row in df.iter_rows(named=True):
            rvalue, rlat, rlon, rdist = ref[row["surrogate_key"]]
            value = row["value"]
            if value is None:
                assert rvalue is None or (missing is not None and rvalue == missing)
            else:
                assert rvalue is not None
                assert math.isclose(value, rvalue, rel_tol=1e-6, abs_tol=1e-9), (row, rvalue)
            assert math.isclose(row["nearestlatitude"], rlat, abs_tol=1e-6), (row, rlat, rlon)
            nlon = self._norm_lon(row["nearestlongitude"])
            assert math.isclose(nlon, rlon, abs_tol=1e-6), (row, rlat, rlon)
            assert row["distance"] < max_km
            assert abs(row["distance"] - rdist) < 0.5, (row, rdist)

    def test_grib1_grib2_versions(self, resource):
        import pytest
        from gribtoarrow import GribReader, GribException

        # Canary Wharf, Manchester (Europe grid) and Houston, San Francisco (US grid).
        # The file holds a Europe grid and a US grid, each as GRIB1 (-180..180
        # longitudes) and GRIB2 (0..360 longitudes).
        locations = pl.DataFrame(
            {"lat": [51.5054, 53.4808, 29.99, 37.77], "lon": [-0.027176, -2.2426, -95.34, -122.41]}
        ).to_arrow()
        path = str(resource) + "/multi_version_multi_grids.grib"

        count = 0
        for message in GribReader(path).with_locations(locations):
            europe = self._norm_lon(message.get_longitude_of_first_point()) < -20 + 0 and False
            lat_first = message.get_latitude_of_first_point()
            expected = [0, 1] if lat_first > 60 else [2, 3]
            self._check_against_reference(message, locations, expected)
            count += 1
        assert count == 12

        # Without filtering, out-of-grid points are an eccodes error, not garbage values.
        reader = GribReader(path).with_locations(locations).with_enabled_station_filtering(False)
        with pytest.raises(GribException):
            for message in reader:
                message.get_data_with_locations()

    def test_filtering_on_and_off_agree_for_in_grid_points(self, resource):
        from gribtoarrow import GribReader

        locations = pl.DataFrame(
            {"lat": [51.5054, 53.4808], "lon": [-0.027176, -2.2426]}
        ).to_arrow()
        path = str(resource) + "/multi_version_multi_grids.grib"

        def run(filtering):
            reader = GribReader(path).with_locations(locations).with_enabled_station_filtering(filtering)
            frames = []
            for message in reader:
                if message.get_latitude_of_first_point() < 60:
                    continue  # US grid: would raise with filtering disabled
                frames.append(pl.from_arrow(message.get_data_with_locations()))
            return pl.concat(frames)

        on, off = run(True), run(False)
        assert on.height == off.height == 12  # 6 Europe messages x 2 points
        cols = ["surrogate_key", "value", "nearestlatitude", "nearestlongitude", "distance"]
        key = ["surrogate_key", "parameterId", "modelNo"] if all(c in on.columns for c in ["parameterId", "modelNo"]) else ["surrogate_key"]
        assert on.select(cols).equals(off.select(cols)) or (
            on.sort(key + cols).select(cols).equals(off.sort(key + cols).select(cols))
        )

    def test_global_grid_reference_check(self, resource):
        from gribtoarrow import GribReader

        lats = [51.5054, 40.0, -33.9, 10.0, 10.0, 10.0]
        lons = [-0.027176, -95.34, 151.2, 179.9, -179.9, -0.1]
        locations = pl.DataFrame({"lat": lats, "lon": lons}).to_arrow()
        reader = GribReader(str(resource) + "/gep01.t00z.pgrb2a.0p50.f003").with_locations(locations)
        n = 0
        for message in reader:
            self._check_against_reference(message, locations, list(range(len(lats))), max_km=40)
            n += 1
            if n >= 3:
                break
        assert n > 0
