"""The camelCase names of the pre snake_case API must keep working as aliases."""

import pytest

from gribtoarrow import GribMessage, GribReader

READER_ALIASES = {
    "withEnabledStationFiltering": "with_enabled_station_filtering",
    "withLocations": "with_locations",
    "withConversions": "with_conversions",
}

MESSAGE_ALIASES = {
    "getChronoDate": "get_chrono_date",
    "getObsDate": "get_obs_date",
    "getPerturbationNumber": "get_perturbation_number",
    "getData": "get_data",
    "getDataWithLocations": "get_data_with_locations",
    "getCodesHandleAddress": "get_codes_handle_address",
    "getObjectAddress": "get_object_address",
    "getParameterId": "get_parameter_id",
    "getGribMessageId": "get_grib_message_id",
    "getModelNumber": "get_model_number",
    "getStep": "get_step",
    "getStepUnits": "get_step_units",
    "getShortName": "get_short_name",
    "getDate": "get_date",
    "getDataType": "get_data_type",
    "getTime": "get_time",
    "getDateNumeric": "get_date_numeric",
    "getTimeNumeric": "get_time_numeric",
    "getLatitudeOfFirstPoint": "get_latitude_of_first_point",
    "getLongitudeOfFirstPoint": "get_longitude_of_first_point",
    "getLatitudeOfLastPoint": "get_latitude_of_last_point",
    "getLongitudeOfLastPoint": "get_longitude_of_last_point",
    "getGridDefinitionTemplateNumber": "get_grid_definition_template_number",
    "iScansNegatively": "i_scans_negatively",
    "jScansPositively": "j_scans_positively",
    "getEditionNumber": "get_edition_number",
    "getNumericParameterOrDefault": "get_numeric_parameter_or_default",
    "getDoubleParameterOrDefault": "get_double_parameter_or_default",
    "getStringParameterOrDefault": "get_string_parameter_or_default",
    "tryGetKey": "try_get_key",
}


@pytest.mark.parametrize(
    "cls, aliases", [(GribReader, READER_ALIASES), (GribMessage, MESSAGE_ALIASES)]
)
def test_aliases_are_the_same_function(cls, aliases):
    for old, new in aliases.items():
        assert hasattr(cls, old), old
        if old in KEYWORD_WRAPPERS:
            continue  # a wrapper so the old keyword names keep working, see test_old_keyword_names
        assert getattr(cls, old) is getattr(cls, new), old


# camelCase names which take arguments by the old (camelCase) keyword names
KEYWORD_WRAPPERS = {
    "withEnabledStationFiltering",
    "getNumericParameterOrDefault",
    "getDoubleParameterOrDefault",
    "getStringParameterOrDefault",
    "tryGetKey",
}


def test_old_keyword_names(resource):
    path = str(resource / "multi_version_multi_grids.grib")
    message = next(iter(GribReader(path)))
    assert message.getNumericParameterOrDefault(parameterName="edition", defaultValue=-1) == message.get_numeric_parameter_or_default("edition")
    assert message.getNumericParameterOrDefault(parameterName="noSuchKey", defaultValue=7) == 7
    assert message.getDoubleParameterOrDefault(parameterName="noSuchKey", defaultValue=1.5) == 1.5
    assert message.getStringParameterOrDefault(parameterName="shortName", defaultValue="x") == message.get_short_name()
    assert message.tryGetKey(parameterName="level") == message.try_get_key("level")
    reader = GribReader(path).withEnabledStationFiltering(enableFiltering=False)
    assert isinstance(reader, GribReader)


def test_old_names_return_identical_results(resource):
    path = str(resource / "multi_version_multi_grids.grib")
    message = next(iter(GribReader(path)))
    new = old = message
    for old_name, new_name in MESSAGE_ALIASES.items():
        if old_name in (
            "getData",
            "getDataWithLocations",
            "getCodesHandleAddress",
            "getObjectAddress",
        ):
            continue
        args = ("step",) if "OrDefault" in old_name or old_name == "tryGetKey" else ()
        assert getattr(old, old_name)(*args) == getattr(new, new_name)(*args), old_name
    assert old.getData().equals(new.get_data())


def test_old_reader_names_chain(resource):
    path = str(resource / "multi_version_multi_grids.grib")
    locations = resource / "test_locations.csv"
    reader = (
        GribReader(path)
        .withLocations(locations)
        .withEnabledStationFiltering(True)
    )
    message = next(iter(reader))
    assert message.getDataWithLocations().equals(
        next(iter(GribReader(path).with_locations(locations))).get_data_with_locations()
    )


def test_deprecated_repeatable_iterator(resource):
    import pytest

    reader = GribReader(str(resource / "multi_version_multi_grids.grib"))
    with pytest.warns(DeprecationWarning, match="with_repeatable_iterator"):
        assert reader.with_repeatable_iterator() is reader
    with pytest.warns(DeprecationWarning):
        assert reader.withRepeatableIterator(True) is reader
    with pytest.warns(DeprecationWarning), pytest.raises(ValueError):
        reader.with_repeatable_iterator(False)
