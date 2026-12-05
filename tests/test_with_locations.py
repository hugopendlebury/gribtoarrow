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
        ).withLocations(locations)

        df = pl.concat(
            pl.from_arrow(message.getDataWithLocations()) for message in reader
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
        # Call getData on reader class without setting any location based data
        df = pl.concat(pl.from_arrow(message.getData()) for message in raw_reader)

        # With 85 messages and 259920 points per message size should be 22093200
        assert len(df) == 22093200
  
        locations = self.__getLocations()

        reader = GribReader(
            str(resource) + "/gep01.t00z.pgrb2a.0p50.f003"
        ).withLocations(locations)

        df = pl.concat(
            pl.from_arrow(message.getDataWithLocations()) for message in reader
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
        ).withLocations(locations)

        df : pl.DataFrame = pl.concat(
            pl.from_arrow(message.getDataWithLocations()) for message in reader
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

    def test_grib1_grib2_versions(self, resource):
        import pytest
        from gribtoarrow import GribReader, GribException

        # Canary Wharf, Manchester (Europe grid) and Houston, San Francisco (US grid).
        # The file holds a Europe grid and a US grid, each as GRIB1 (-180..180
        # longitudes) and GRIB2 (0..360 longitudes).
        locations = pl.DataFrame(
            {"lat": [51.5054, 53.4808, 29.99, 37.77], "lon": [-0.027176, 2.2426, -95.34, -122.41]}
        ).to_arrow()
        path = str(resource) + "/multi_version_multi_grids.grib"

        df = pl.concat(
            pl.from_arrow(message.getDataWithLocations())
            for message in GribReader(path).withLocations(locations)
        )

        # Each message only returns the locations inside its own grid, for both editions.
        europe = df.filter(pl.col("lon") > -20)
        us = df.filter(pl.col("lon") < -20)
        assert europe.height == 12  # 6 Europe messages x 2 locations
        assert us.height == 12  # 6 US messages x 2 locations
        assert sorted(europe["surrogate_key"].unique().to_list()) == [0, 1]
        assert sorted(us["surrogate_key"].unique().to_list()) == [2, 3]

        # Without filtering, out-of-grid points are an eccodes error, not garbage values.
        reader = GribReader(path).withLocations(locations).withEnabledStationFiltering(False)
        with pytest.raises(GribException):
            for message in reader:
                message.getDataWithLocations()
