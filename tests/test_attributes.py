import datetime
import math
import polars as pl

class TestFilterMessageId:
    def test_attributes(self, resource):
        from gribtoarrow import GribReader

        reader = GribReader(str(resource) + "/gep01.t00z.pgrb2a.0p50.f003")

        message = next(iter(reader))

        assert 156 == message.get_parameter_id()
        assert 0 == message.get_grib_message_id()
        assert 1 == message.get_model_number()
        assert 3 == message.get_step()
        assert "h" == message.get_step_units()
        assert "gh" == message.get_short_name()
        assert "20231208" == message.get_date()
        assert "0000" == message.get_time()
        assert 20231208 == message.get_date_numeric()
        assert 0 == message.get_time_numeric()
        assert datetime.datetime(2023, 12, 8) == message.get_chrono_date()
        assert datetime.datetime(2023, 12, 8, 3, 0) == message.get_obs_date()
        assert 90.0 == message.get_latitude_of_first_point()
        assert 0.0 == message.get_longitude_of_first_point()
        assert -90.0 == message.get_latitude_of_last_point()
        assert 359.5 == message.get_longitude_of_last_point()
        assert 2 == message.get_edition_number()
        assert message.i_scans_negatively() is False
        assert message.j_scans_positively() is False
        assert message.get_data_type() == "pf"

    def test_default_missingKeys(self, resource):
        from gribtoarrow import GribReader

        reader = GribReader(str(resource) + "/gep01.t00z.pgrb2a.0p50.f003")

        message = next(iter(reader))
        #key exists so should get value
        assert 156 == message.get_numeric_parameter_or_default("paramId")
        #key doesn't exist (deliberate typo and no default specified)
        assert -9999 == message.get_numeric_parameter_or_default("paramid")
        #key doesn't exist and default specified
        assert -123 == message.get_numeric_parameter_or_default("paramid", -123)
        #key doesn't exist and default specified as namedArg
        assert -123 == message.get_numeric_parameter_or_default("paramid", default_value=-123)
        #key exists should return value
        assert 90.0 == message.get_double_parameter_or_default("latitudeOfFirstGridPointInDegrees")
        #key doesn't exist should return value (NaN)
        result = message.get_double_parameter_or_default("latitudeOfFirstGridPointInDegreesPleaseBoss")
        assert(math.isnan(result) == True)
        #key doesn't exist default specified should return requested default
        result = message.get_double_parameter_or_default("latitudeOfFirstGridPointInDegreesPleaseBoss", 99.99)
        assert round(result,2) == round(99.99,2)
        assert "gh" == message.get_string_parameter_or_default("shortName")
        #String key does exist should return default (empty string)
        assert "" == message.get_string_parameter_or_default("elChapo")
        #String key does exist should return user specified key
        assert "shorty" == message.get_string_parameter_or_default("elChapo", "shorty")

    def test_tryGetKey(self, resource):
        from gribtoarrow import GribReader

        # Locations are Canary Wharf,Manchester & kristiansand
        locations = pl.DataFrame(
            {"lat": [51.5054, 53.4808, 58.1599], "lon": [-0.027176, 2.2426, 8.0182]}
        ).to_arrow()

        reader = GribReader(str(resource) + "/gep01.t00z.pgrb2a.0p50.f003").with_locations(locations)

        message = next(iter(reader))
        #key exists so should get value
        assert 156 == message.try_get_key("paramId")
        #key doesn't exist (deliberate typo and no default specified)
        assert None == message.try_get_key("paramid")
        #key exists should return value
        assert 90.0 == message.try_get_key("latitudeOfFirstGridPointInDegrees")
        #key doesn't exist should return value (NaN)
        assert None == message.try_get_key("latitudeOfFirstGridPointInDegreesPleaseBoss")
        assert "gh" == message.try_get_key("shortName")
        #String key does exist should return None
        assert None == message.try_get_key("elChapo")

        #The next example it to show how we can use try_get_key (in c# you can return a bool and use ref)
        #from python 3.8 we can do this with walrus
        messages = []
        for message in reader:
            msg = pl.from_arrow(message.get_data_with_locations()).with_columns([
                #We know this columns doesn't exist but want a different default
                pl.lit(key).alias("Shorty") if(key := message.try_get_key("elChapo")) else pl.lit("sinaloa").alias("Shorty")
            ])
            messages.append(msg)
    
        df : pl.DataFrame = pl.concat(messages)
        assert all(x == "sinaloa" for x in df["Shorty"].to_list())
        

        

