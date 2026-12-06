import gc

import polars as pl
import pyarrow as pa

GEP = "/gep01.t00z.pgrb2a.0p50.f003"


class TestPyCapsule:
    def test_pyarrow_table_from_message(self, resource):
        from gribtoarrow import GribReader

        message = next(iter(GribReader(str(resource) + GEP)))
        table = pa.table(message)

        assert table.column_names == ["Latitudes", "Longitudes", "Values"]
        assert all(t == pa.float64() for t in table.schema.types)
        assert table.num_rows == 259920
        assert table.equals(message.get_data())

    def test_polars_from_arrow_message(self, resource):
        from gribtoarrow import GribReader

        message = next(iter(GribReader(str(resource) + GEP)))
        # polars treats any bare Arrow stream as a Series of structs (one field per column)
        series = pl.from_arrow(message)
        assert isinstance(series, pl.Series)
        assert series.len() == 259920
        assert series.struct.unnest().equals(pl.from_arrow(message.get_data()))

        # pl.DataFrame(...) accepts the stream directly and gives the table
        df = pl.DataFrame(message)
        assert df.columns == ["Latitudes", "Longitudes", "Values"]
        assert df.height == 259920
        assert df.equals(pl.from_arrow(message.get_data()))

    def test_stream_can_be_consumed_repeatedly(self, resource):
        from gribtoarrow import GribReader

        message = next(iter(GribReader(str(resource) + GEP)))
        first = pa.table(message)
        second = pa.table(message)
        assert first.equals(second)

    def test_exported_data_outlives_message_and_reader(self, resource):
        from gribtoarrow import GribReader

        reader = GribReader(str(resource) + GEP)
        message = next(iter(reader))
        table = pa.table(message)
        expected = table.to_pydict()
        del message, reader
        gc.collect()

        assert table.to_pydict() == expected
        assert table.num_rows == 259920

    def test_with_locations_accepts_polars_dataframe(self, resource):
        from gribtoarrow import GribReader

        locations = pl.DataFrame(
            {"lat": [51.5054, 53.4808], "lon": [-0.027176, 2.2426], "name": ["Canary Wharf", "Manchester"]}
        )

        reader = GribReader(str(resource) + GEP).with_locations(locations)
        tables = [message.get_data_with_locations() for message in reader]
        df = pl.concat(pl.from_arrow(t) for t in tables)

        assert len(df) == 170
        assert tables[0].column_names[:4] == ["surrogate_key", "lat", "lon", "name"]
        assert set(df["name"].to_list()) == {"Canary Wharf", "Manchester"}

    def test_with_locations_polars_matches_arrow(self, resource):
        from gribtoarrow import GribReader

        data = {"lat": [51.5054, 53.4808], "lon": [-0.027176, 2.2426]}

        def run(locations):
            reader = GribReader(str(resource) + GEP).with_locations(locations)
            return pa.concat_tables(m.get_data_with_locations() for m in reader)

        assert run(pl.DataFrame(data)).equals(run(pa.table(data)))

    def test_with_conversions_accepts_polars_dataframe(self, resource):
        from gribtoarrow import GribReader

        locations = pl.DataFrame({"lat": [51.5054], "lon": [-0.027176]})
        conversions = pl.DataFrame(
            {
                "parameterId": [167],
                "addition_value": [None],
                "subtraction_value": [273.15],
                "multiplication_value": [None],
                "division_value": [None],
                "ceiling_value": [None],
            },
            schema_overrides={c: pl.Float64 for c in (
                "addition_value", "subtraction_value", "multiplication_value", "division_value", "ceiling_value")},
        )

        def values(reader):
            return {
                m.get_parameter_id(): m.get_data_with_locations()["value"].to_pylist()
                for m in reader
                if m.get_parameter_id() == 167
            }

        plain = values(GribReader(str(resource) + GEP).with_locations(locations))
        converted = values(GribReader(str(resource) + GEP).with_locations(locations).with_conversions(conversions))

        assert plain and converted
        assert converted[167][0] == plain[167][0] - 273.15
