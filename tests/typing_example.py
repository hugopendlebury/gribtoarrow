"""Type checked in CI (`ty check`, see pyproject.toml); not collected by pytest. Mixes snake_case and camelCase."""

import datetime

import pyarrow as pa

import gribtoarrow
from gribtoarrow import GribMessage, GribReader


def snake_case(path: str, locations: pa.Table) -> None:
    reader: GribReader = (
        GribReader(path)
        .with_locations(locations)
        .with_enabled_station_filtering(True)
        .with_repeatable_iterator()
    )
    for msg in reader:
        m: GribMessage = msg
        table: pa.Table = m.get_data()
        located: pa.Table = m.get_data_with_locations()
        when: datetime.datetime = m.get_chrono_date()
        step: int = m.get_step()
        name: str = m.get_short_name()
        flag: bool = m.i_scans_negatively()
        key: int | float | str | None = m.try_get_key("gridType")
        lat: float = m.get_latitude_of_first_point()
        fallback: str = m.get_string_parameter_or_default("gridType", "none")
        print(table, located, when, step, name, flag, key, lat, fallback)


def camel_case(path: str, conversions: str) -> None:
    reader: GribReader = (
        GribReader(path).withConversions(conversions).withRepeatableIterator(True)
    )
    for msg in reader:
        table: pa.Table = msg.getData()
        param: int = msg.getParameterId()
        when: datetime.datetime = msg.getObsDate()
        scans: bool = msg.jScansPositively()
        key: int | float | str | None = msg.tryGetKey("step")
        print(table, param, when, scans, key)


def common_api(path: str) -> None:
    from gribtoarrow import Field, FieldReader

    reader: FieldReader[GribMessage] = GribReader(path).where(variable="2t", level=[0, 2])
    selected: FieldReader[GribMessage] = reader.where(valid_time=slice(datetime.datetime(2024, 1, 1), None))
    for field in selected:
        f: Field = field
        name: str = f.variable
        level: float | None = f.level
        valid: datetime.datetime = f.valid_time
        member: int | None = f.member
        print(name, level, valid, member)
    names: list[str] = list(selected.map(lambda m: m.variable))
    table: pa.Table = selected.to_table()
    geo: pa.Table = selected.to_table(geometry="wkb")
    with_points: pa.Table = gribtoarrow.geometry.add_geometry(table, "point")
    print(names, table, geo, with_points)
