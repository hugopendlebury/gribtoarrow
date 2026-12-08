import json
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.parquet as pq
import pytest

import gribtoarrow
from gribtoarrow import cli

TESTS = Path(__file__).resolve().parent
ONE_DAY = TESTS / "ecmwfaifs0h.grib"  # 2 m temperature (2t) at step 0
SIX_HOURS = TESTS / "ecmwfaifs6h.grib"  # the same variable at step 6
CITIES_CSV = "name,lat,lon\nLondon,51.51,-0.13\nHouston,29.76,-95.37\n"


@pytest.fixture()
def cities(tmp_path):
    path = tmp_path / "cities.csv"
    path.write_text(CITIES_CSV)
    return path


def _message_count(path):
    return sum(1 for _ in gribtoarrow.open(str(path)))


# ---------------------------------------------------------------------------
# --where
# ---------------------------------------------------------------------------


def test_parse_where_types_values():
    selection = cli.parse_where(
        [
            "variable=10u,2t",
            "step=0,6",
            "level=2",
            "gridType=regular_ll",
            "valid_time=2024-03-17T18",
        ]
    )

    assert selection == {
        "variable": ["10u", "2t"],
        "step": [0, 6],
        "level": 2,
        "gridType": "regular_ll",
        "valid_time": cli.datetime.datetime(2024, 3, 17, 18),
    }


def test_parse_where_keeps_variable_names_that_look_like_numbers():
    assert cli.parse_where(["variable=10"]) == {"variable": "10"}


@pytest.mark.parametrize("items", [["step"], ["=6"], ["step="], ["step=0", "step=6"]])
def test_parse_where_rejects_malformed_items(items):
    with pytest.raises(cli.CliError):
        cli.parse_where(items)


def test_parse_where_rejects_a_bad_time():
    with pytest.raises(cli.CliError, match="ISO 8601"):
        cli.parse_where(["valid_time=yesterday"])


# ---------------------------------------------------------------------------
# info
# ---------------------------------------------------------------------------


def test_info_lists_one_row_per_field(capsys):
    assert cli.main(["info", str(ONE_DAY), "-f", "csv"]) == 0

    rows = capsys.readouterr().out.splitlines()
    assert rows[0].split(",")[:4] == ['"file"', '"field"', '"variable"', '"level_type"']
    assert len(rows) - 1 == _message_count(ONE_DAY)


def test_info_json_respects_where(capsys):
    assert cli.main(["info", str(ONE_DAY), "--where", "variable=2t", "-f", "json"]) == 0

    records = json.loads(capsys.readouterr().out)
    assert records and {record["variable"] for record in records} == {"2t"}
    assert records[0]["file"] == str(ONE_DAY)


def test_info_writes_a_parquet_file(tmp_path):
    out = tmp_path / "fields.parquet"

    assert cli.main(["info", str(ONE_DAY), str(SIX_HOURS), "-o", str(out)]) == 0

    table = pq.read_table(out)
    assert table.num_rows == _message_count(ONE_DAY) + _message_count(SIX_HOURS)
    assert table.column_names[0] == "file"


# ---------------------------------------------------------------------------
# convert
# ---------------------------------------------------------------------------


def test_convert_to_parquet_has_the_api_columns(tmp_path):
    out = tmp_path / "t2m.parquet"

    assert (
        cli.main(["convert", str(ONE_DAY), "--where", "variable=2t", "-o", str(out)])
        == 0
    )

    table = pq.read_table(out)
    expected = gribtoarrow.open(str(ONE_DAY)).where(variable="2t").to_table()
    assert table.num_rows == expected.num_rows
    assert table.column_names == ["file", *expected.column_names]
    assert set(table["shortName"].to_pylist()) == {"2t"}


def test_convert_csv_goes_to_stdout(capsys):
    assert cli.main(["convert", str(SIX_HOURS), "--where", "variable=2t"]) == 0

    lines = capsys.readouterr().out.splitlines()
    assert lines[0].startswith('"file","message_id","shortName"')
    assert all(str(SIX_HOURS) in line for line in lines[1:3])


def test_convert_several_files_keeps_each_file_name(tmp_path):
    out = tmp_path / "both.arrow"

    assert (
        cli.main(
            [
                "convert",
                str(ONE_DAY),
                str(SIX_HOURS),
                "--where",
                "variable=2t",
                "-o",
                str(out),
            ]
        )
        == 0
    )

    table = pa.ipc.open_file(out).read_all()
    assert set(table["file"].to_pylist()) == {str(ONE_DAY), str(SIX_HOURS)}
    assert table.num_rows == sum(
        gribtoarrow.open(str(path)).where(variable="2t").to_table().num_rows
        for path in (ONE_DAY, SIX_HOURS)
    )


def test_convert_binary_format_to_stdout_is_refused(capsys):
    assert cli.main(["convert", str(ONE_DAY), "-f", "parquet"]) == cli.EXIT_USAGE
    assert "give a file name" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# points
# ---------------------------------------------------------------------------


def _api_points(path, cities, **options):
    reader = gribtoarrow.open(str(path)).where(variable="2t")
    return reader.with_locations(str(cities), **options).to_table().to_pylist()


def test_points_nearest_valid_matches_the_api(tmp_path, cities):
    out = tmp_path / "points.json"

    assert (
        cli.main(
            [
                "points",
                str(ONE_DAY),
                "--where",
                "variable=2t",
                "--locations",
                str(cities),
                "--nearest",
                "valid",
                "-o",
                str(out),
            ]
        )
        == 0
    )

    got = json.loads(out.read_text())
    expected = _api_points(ONE_DAY, cities, nearest="valid")
    assert (
        [row["name"] for row in got]
        == [row["name"] for row in expected]
        == ["London", "Houston"]
    )
    assert [row["value"] for row in got] == pytest.approx(
        [row["value"] for row in expected]
    )


def test_points_idw_gives_one_row_per_location(tmp_path, cities):
    out = tmp_path / "idw.csv"

    assert (
        cli.main(
            [
                "points",
                str(ONE_DAY),
                "--where",
                "variable=2t",
                "--locations",
                str(cities),
                "--neighbours",
                "4",
                "--interpolate",
                "idw",
                "-o",
                str(out),
            ]
        )
        == 0
    )

    table = pa.Table.from_pydict(_read_csv(out))
    assert table.num_rows == 2
    expected = _api_points(ONE_DAY, cities, neighbours=4, interpolate="idw")
    assert table["value"].to_pylist() == pytest.approx(
        [row["value"] for row in expected]
    )


def test_points_local_time_adds_the_timezone(capsys, cities):
    pytest.importorskip("tzfpy")

    assert (
        cli.main(
            [
                "points",
                str(ONE_DAY),
                "--where",
                "variable=2t",
                "--locations",
                str(cities),
                "--local-time",
            ]
        )
        == 0
    )

    header = capsys.readouterr().out.splitlines()[0]
    assert header.endswith('"timezone","local_datetime"')


def test_points_needs_an_existing_locations_file(tmp_path, capsys):
    assert (
        cli.main(["points", str(ONE_DAY), "--locations", str(tmp_path / "missing.csv")])
        == cli.EXIT_INPUT
    )
    assert "no such locations file" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# errors and the command itself
# ---------------------------------------------------------------------------


def test_a_missing_input_is_reported_without_a_traceback(capsys):
    assert cli.main(["info", str(TESTS / "does_not_exist.grib")]) == cli.EXIT_INPUT

    err = capsys.readouterr().err
    assert (
        err.strip()
        == f"gribtoarrow: error: no such file: {TESTS / 'does_not_exist.grib'}"
    )


def test_an_output_format_must_be_known(capsys):
    assert cli.main(["convert", str(ONE_DAY), "-o", "values.txt"]) == cli.EXIT_USAGE
    assert "use --format" in capsys.readouterr().err


def test_python_module_entry_point_runs(tmp_path):
    # run outside the repository, so the installed package is imported and not the source tree
    result = subprocess.run(
        [sys.executable, "-m", "gribtoarrow", "info", str(ONE_DAY), "-f", "json"],
        capture_output=True,
        text=True,
        check=False,
        cwd=tmp_path,
    )

    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)


def _read_csv(path):
    table = pa_csv.read_csv(path)
    return {name: table[name].to_pylist() for name in table.column_names}


# ---------------------------------------------------------------------------
# empty results, --limit, describe, --key, jsonl and exit codes
# ---------------------------------------------------------------------------


def test_a_where_that_matches_nothing_warns_and_exits_0(capsys):
    assert cli.main(["info", str(ONE_DAY), "--where", "variable=nosuch"]) == 0
    assert "matched nothing" in capsys.readouterr().err


def test_strict_makes_an_empty_match_exit_4(capsys):
    assert (
        cli.main(["convert", str(ONE_DAY), "--where", "variable=nosuch", "--strict"])
        == cli.EXIT_NO_MATCH
    )
    assert "matched nothing" in capsys.readouterr().err


def test_an_empty_convert_keeps_the_value_columns(capsys):
    assert cli.main(["convert", str(ONE_DAY), "--where", "variable=nosuch"]) == 0
    header = capsys.readouterr().out.splitlines()[0]
    assert header.endswith('"Latitudes","Longitudes","Values"')


def test_limit_caps_the_rows_and_says_so(tmp_path, capsys):
    out = tmp_path / "few.json"
    assert (
        cli.main(
            [
                "convert",
                str(ONE_DAY),
                "--where",
                "variable=2t",
                "--limit",
                "3",
                "-o",
                str(out),
            ]
        )
        == 0
    )
    assert len(json.loads(out.read_text())) == 3
    assert "showing 3 of" in capsys.readouterr().err


def test_limit_zero_writes_only_the_header(capsys):
    assert (
        cli.main(["convert", str(ONE_DAY), "--where", "variable=2t", "--limit", "0"])
        == 0
    )
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 1 and lines[0].startswith('"file"')


def test_describe_info_lists_the_columns(capsys):
    assert cli.main(["describe", "info", "-f", "json"]) == 0
    records = json.loads(capsys.readouterr().out)
    assert [record["column"] for record in records][:3] == ["file", "field", "variable"]


def test_describe_convert_matches_the_output_columns(tmp_path):
    out = tmp_path / "schema.json"
    assert cli.main(["describe", "convert", "-o", str(out)]) == 0
    names = [record["column"] for record in json.loads(out.read_text())]
    assert names == cli._CONVERT_SCHEMA.names
    real = gribtoarrow.open(str(ONE_DAY)).where(variable="2t").to_table()
    assert (
        names[1:] == real.column_names
    )  # the first column is the file, added by the CLI


def test_describe_points_needs_a_file(cities, capsys):
    assert (
        cli.main(["describe", "points", "--locations", str(cities), "-f", "json"])
        == cli.EXIT_USAGE
    )


def test_describe_points_reads_the_columns_of_the_first_field(cities, capsys):
    assert (
        cli.main(
            [
                "describe",
                "points",
                str(ONE_DAY),
                "--where",
                "variable=2t",
                "--locations",
                str(cities),
                "--nearest",
                "valid",
                "-f",
                "json",
            ]
        )
        == 0
    )
    names = [record["column"] for record in json.loads(capsys.readouterr().out)]
    assert names[0] == "file" and "value" in names and "distance" in names


def test_info_key_adds_a_column(tmp_path):
    out = tmp_path / "keys.json"
    assert cli.main(["info", str(ONE_DAY), "--key", "paramId", "-o", str(out)]) == 0
    assert json.loads(out.read_text())[0]["paramId"] == "167"


def test_info_key_cannot_clash_with_a_column():
    assert cli.main(["info", str(ONE_DAY), "--key", "variable"]) == cli.EXIT_USAGE


def test_jsonl_is_one_record_per_line(tmp_path):
    out = tmp_path / "rows.jsonl"
    assert cli.main(["info", str(ONE_DAY), "-o", str(out)]) == 0
    lines = out.read_text().splitlines()
    assert lines and all(json.loads(line)["variable"] for line in lines)


def test_an_unreadable_input_exits_3_with_a_code(tmp_path, capsys):
    bad = tmp_path / "bad.grib"
    bad.write_text("not grib\n")
    assert cli.main(["--error-format", "json", "info", str(bad)]) == cli.EXIT_INPUT
    error = json.loads(capsys.readouterr().err)["error"]
    assert error["code"] == "unreadable_input"
    assert str(bad) in error["message"]


def test_a_bad_where_is_a_usage_error_in_json(capsys):
    assert (
        cli.main(["--error-format", "json", "info", str(ONE_DAY), "--where", "step"])
        == cli.EXIT_USAGE
    )
    assert json.loads(capsys.readouterr().err)["error"]["code"] == "usage"


def test_an_unwritable_output_exits_1(tmp_path, capsys):
    target = tmp_path / "no" / "such" / "dir" / "x.csv"
    assert cli.main(["info", str(ONE_DAY), "-o", str(target)]) == cli.EXIT_ERROR
    assert "cannot write" in capsys.readouterr().err
