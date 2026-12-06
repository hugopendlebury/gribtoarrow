import datetime

import pyarrow as pa
import pyarrow.compute as pc
import pytest

import gribtoarrow._reader as reader_module
from gribtoarrow import Field, FieldReader, GribMessage, GribReader

GRIB2_ENSEMBLE = "gep01.t00z.pgrb2a.0p50.f003"  # 85 GRIB2 messages of member 1, several variables and levels
GRIB1 = "norway.grb"  # 510 GRIB1 messages, no ensemble
MULTI = "multi_version_multi_grids.grib"  # GRIB1 and GRIB2, 2 grids, members 1 and 2


def open_reader(resource, name):
    return GribReader(str(resource / name)).with_repeatable_iterator()


class TestProtocols:
    def test_runtime_conformance(self, resource):
        reader = open_reader(resource, GRIB2_ENSEMBLE)
        assert isinstance(reader, FieldReader)
        assert isinstance(next(iter(reader)), Field)

    def test_not_a_field_reader(self):
        assert not isinstance(object(), FieldReader)
        assert not isinstance("text", Field)


class TestFieldProperties:
    def test_grib2(self, resource):
        message = next(iter(open_reader(resource, GRIB2_ENSEMBLE)))
        assert message.variable == "gh" == message.get_short_name()
        assert message.level == 10.0
        assert message.level_type == "isobaricInhPa"
        assert message.reference_time == datetime.datetime(2023, 12, 8, 0, 0)
        assert message.valid_time == datetime.datetime(2023, 12, 8, 3, 0)
        assert message.step == 3 == message.get_step()
        assert message.member == 1
        assert message.units == "gpm"
        assert len(message.grid_id) == 32  # an md5

    def test_grib1(self, resource):
        message = next(iter(open_reader(resource, GRIB1)))
        assert message.get_edition_number() == 1
        assert message.valid_time == datetime.datetime(2024, 1, 2, 15, 0)
        assert message.reference_time == datetime.datetime(2024, 1, 2, 15, 0)
        assert message.level_type == "heightAboveGround"
        assert message.member is None
        assert message.grid_id  # GRIB1 has md5Section2 and not md5GridSection

    def test_missing_keys_give_none(self, resource):
        message = next(iter(open_reader(resource, "ecmwfaifs6h.grib")))
        assert message.member is None
        assert message.try_get_key("noSuchKey") is None

    def test_same_grid_same_id(self, resource):
        ids = [m.grid_id for m in open_reader(resource, GRIB2_ENSEMBLE)]
        assert len(set(ids)) == 1
        grids = {m.grid_id for m in open_reader(resource, MULTI)}
        assert len(grids) > 1


class TestWhere:
    def all_messages(self, resource, name):
        return list(open_reader(resource, name))

    def test_variable(self, resource):
        everything = self.all_messages(resource, GRIB2_ENSEMBLE)
        selected = list(open_reader(resource, GRIB2_ENSEMBLE).where(variable="t"))
        assert 0 < len(selected) < len(everything)
        assert {m.variable for m in selected} == {"t"}
        assert len(selected) == sum(m.variable == "t" for m in everything)

    def test_list_and_set_membership(self, resource):
        for wanted in (["t", "u"], ("t", "u"), {"t", "u"}):
            selected = list(open_reader(resource, GRIB2_ENSEMBLE).where(variable=wanted))
            assert {m.variable for m in selected} == {"t", "u"}

    def test_level_and_level_type(self, resource):
        selected = list(open_reader(resource, GRIB2_ENSEMBLE).where(level=500, level_type="isobaricInhPa"))
        assert selected
        assert all(m.level == 500 and m.level_type == "isobaricInhPa" for m in selected)

    def test_step_and_member(self, resource):
        assert len(list(open_reader(resource, GRIB2_ENSEMBLE).where(step=3))) == 85
        assert list(open_reader(resource, GRIB2_ENSEMBLE).where(step=4)) == []
        multi = self.all_messages(resource, MULTI)
        two = list(open_reader(resource, MULTI).where(member=2))
        assert len(two) == sum(m.member == 2 for m in multi) == 4
        assert len(list(open_reader(resource, GRIB1).where(member=None))) == 510

    def test_valid_time_scalar_and_slice(self, resource):
        t = datetime.datetime
        assert len(list(open_reader(resource, GRIB1).where(valid_time=t(2024, 1, 2, 15)))) > 0
        everything = self.all_messages(resource, GRIB1)
        expected = [
            m.get_grib_message_id() for m in everything if t(2024, 1, 2, 16) <= m.valid_time < t(2024, 1, 2, 18)
        ]
        selected = list(open_reader(resource, GRIB1).where(valid_time=slice(t(2024, 1, 2, 16), t(2024, 1, 2, 18))))
        assert [m.get_grib_message_id() for m in selected] == expected
        assert expected
        # stop is exclusive, open ended slices work
        assert not list(open_reader(resource, GRIB1).where(valid_time=slice(None, t(2024, 1, 2, 15))))
        late = list(open_reader(resource, GRIB1).where(valid_time=slice(t(2024, 1, 17), None)))
        assert late and all(m.valid_time >= t(2024, 1, 17) for m in late)

    def test_timezone_aware_valid_time(self, resource):
        aware = datetime.datetime(2023, 12, 8, 3, 0, tzinfo=datetime.timezone.utc)
        assert len(list(open_reader(resource, GRIB2_ENSEMBLE).where(valid_time=aware))) == 85

    def test_reference_time(self, resource):
        reference = datetime.datetime(2023, 12, 8)
        assert len(list(open_reader(resource, GRIB2_ENSEMBLE).where(reference_time=reference))) == 85

    def test_raw_eccodes_key(self, resource):
        everything = self.all_messages(resource, MULTI)
        selected = list(open_reader(resource, MULTI).where(editionNumber=2))
        assert selected and all(m.get_edition_number() == 2 for m in selected)
        assert len(selected) == sum(m.get_edition_number() == 2 for m in everything)
        assert len(list(open_reader(resource, MULTI).where(editionNumber=[1, 2]))) == len(everything)
        assert len(list(open_reader(resource, MULTI).where(shortName="10u"))) == 6
        assert not list(open_reader(resource, MULTI).where(noSuchKey="x"))

    def test_unsupported_slice_step(self, resource):
        with pytest.raises(ValueError):
            open_reader(resource, GRIB1).where(level=slice(0, 10, 2))

    def test_chaining_combines_with_and(self, resource):
        both = list(open_reader(resource, GRIB2_ENSEMBLE).where(variable="t").where(level=[500, 850]))
        assert both
        assert {(m.variable, m.level) for m in both} <= {("t", 500.0), ("t", 850.0)}
        one_call = list(open_reader(resource, GRIB2_ENSEMBLE).where(variable="t", level=[500, 850]))
        assert [m.get_grib_message_id() for m in both] == [m.get_grib_message_id() for m in one_call]

    def test_message_id_is_the_position_in_the_file(self, resource):
        ids = [m.get_grib_message_id() for m in open_reader(resource, GRIB2_ENSEMBLE).where(variable="t")]
        every = [m.get_grib_message_id() for m in open_reader(resource, GRIB2_ENSEMBLE) if m.variable == "t"]
        assert ids == every and ids != list(range(len(ids)))

    def test_reiteration_keeps_the_filter(self, resource):
        reader = open_reader(resource, GRIB2_ENSEMBLE).where(variable="t")
        assert len(list(reader)) == len(list(reader)) > 0

    def test_to_table(self, resource):
        full = open_reader(resource, GRIB2_ENSEMBLE).to_table()
        table = open_reader(resource, GRIB2_ENSEMBLE).where(variable="t", level=500).to_table()
        mask = pc.and_(pc.equal(full["shortName"].cast(pa.string()), "t"), pc.equal(full["level"], 500))
        expected = full.filter(mask)
        assert table.num_rows == expected.num_rows > 0
        assert table.equals(expected)

    def test_to_table_empty_selection(self, resource):
        table = open_reader(resource, GRIB2_ENSEMBLE).where(variable="nothing").to_table()
        assert table.num_rows == 0
        assert "shortName" in table.column_names

    def test_map(self, resource):
        names = list(open_reader(resource, GRIB2_ENSEMBLE).where(variable=["t", "u"]).map(lambda m: m.variable))
        assert names and set(names) == {"t", "u"}

    def test_with_locations(self, resource):
        locations = pa.table({"lat": [51.5, 40.0], "lon": [0.0, 10.0]})
        path = str(resource / GRIB2_ENSEMBLE)
        full = GribReader(path).with_locations(locations).to_table()
        selected = GribReader(path).where(variable="t").with_locations(locations).to_table()
        assert 0 < selected.num_rows < full.num_rows
        assert len(set(selected["parameterId"].to_pylist())) == 1

    def test_to_parquet(self, resource, tmp_path):
        result = open_reader(resource, GRIB2_ENSEMBLE).where(variable="t").to_parquet(tmp_path / "out", max_workers=2)
        expected = open_reader(resource, GRIB2_ENSEMBLE).where(variable="t").to_table()
        assert result.messages == len(list(open_reader(resource, GRIB2_ENSEMBLE).where(variable="t")))
        assert result.rows == expected.num_rows

    def test_excluded_messages_are_not_decoded(self, resource, monkeypatch):
        decoded = []
        original = reader_module._to_table

        def counting(obj):
            decoded.append(1)
            return original(obj)

        monkeypatch.setattr(reader_module, "_to_table", counting)
        reader = open_reader(resource, GRIB2_ENSEMBLE)
        wanted = sum(1 for m in reader if m.variable == "t")
        assert 0 < wanted < 85
        assert decoded == []  # reading the metadata decodes nothing
        reader.where(variable="t").to_table(max_workers=2)
        assert len(decoded) == wanted

    def test_chainable_methods_return_the_reader(self, resource):
        reader = open_reader(resource, GRIB2_ENSEMBLE)
        assert reader.where(variable="t") is reader
        conversions = pa.table(
            {
                "parameterId": [130],
                "addition_value": pa.array([None], pa.float64()),
                "subtraction_value": [273.15],
                "multiplication_value": pa.array([None], pa.float64()),
                "division_value": pa.array([None], pa.float64()),
                "ceiling_value": pa.array([None], pa.float64()),
            }
        )
        assert reader.with_conversions(conversions) is reader
        assert isinstance(next(iter(reader)), GribMessage)
