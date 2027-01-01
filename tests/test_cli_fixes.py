"""Tests for the fixes from the review of the command line tool (issue #34)."""

import json
from pathlib import Path

import pytest
from gribtoarrow import cli

TESTS = Path(__file__).resolve().parent
ONE_DAY = TESTS / "ecmwfaifs0h.grib"
CITIES = "name,lat,lon\nLondon,51.51,-0.13\nHouston,29.76,-95.37\n"


@pytest.fixture()
def cities(tmp_path):
    path = tmp_path / "cities.csv"
    path.write_text(CITIES)
    return path


def _points_columns(capsys, cities, *options):
    assert (
        cli.main(
            [
                "points",
                str(ONE_DAY),
                "--where",
                "variable=2t",
                "--locations",
                str(cities),
                *options,
                "-f",
                "json",
            ]
        )
        == 0
    )
    return list(json.loads(capsys.readouterr().out)[0])


def _described_columns(capsys, cities, *options):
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
                *options,
                "-f",
                "json",
            ]
        )
        == 0
    )
    return [record["column"] for record in json.loads(capsys.readouterr().out)]


# ---------------------------------------------------------------------------
# describe points gives the columns points writes
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "options",
    [
        [],
        ["--nearest", "valid"],
        ["--neighbours", "4"],
        ["--neighbours", "4", "--interpolate", "idw"],
        ["--interpolate", "bilinear"],
        ["--local-time"],
    ],
)
def test_describe_points_matches_the_points_output(capsys, cities, options):
    if "--local-time" in options:
        pytest.importorskip("tzfpy")
    described = _described_columns(capsys, cities, *options)
    written = _points_columns(capsys, cities, *options)
    assert described == written


# ---------------------------------------------------------------------------
# --strict counts fields, not rows
# ---------------------------------------------------------------------------


def test_a_header_only_locations_file_is_not_a_no_match(tmp_path, capsys):
    locations = tmp_path / "empty.csv"
    locations.write_text("name,lat,lon\n")

    assert (
        cli.main(
            [
                "points",
                str(ONE_DAY),
                "--where",
                "variable=2t",
                "--locations",
                str(locations),
                "--strict",
            ]
        )
        == 0
    )
    assert "matched nothing" not in capsys.readouterr().err


def test_a_where_matching_no_field_is_still_a_no_match(cities, capsys):
    assert (
        cli.main(
            [
                "points",
                str(ONE_DAY),
                "--where",
                "variable=nosuch",
                "--locations",
                str(cities),
                "--strict",
            ]
        )
        == cli.EXIT_NO_MATCH
    )


# ---------------------------------------------------------------------------
# exit codes
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("options", [["--neighbours", "0"], ["--interpolate", "idw"]])
def test_a_bad_points_option_is_a_usage_error(cities, capsys, options):
    assert (
        cli.main(["points", str(ONE_DAY), "--locations", str(cities), *options])
        == cli.EXIT_USAGE
    )


def test_a_truncated_grib_file_exits_3_from_convert(tmp_path, capsys):
    truncated = tmp_path / "truncated.grib"
    truncated.write_bytes(ONE_DAY.read_bytes()[:300])

    assert cli.main(["convert", str(truncated)]) == cli.EXIT_INPUT
    assert "cannot read" in capsys.readouterr().err


def test_a_malformed_locations_file_exits_3_with_its_own_code(capsys):
    assert (
        cli.main(
            [
                "--error-format",
                "json",
                "points",
                str(ONE_DAY),
                "--locations",
                str(TESTS / "badfile.csv"),
            ]
        )
        == cli.EXIT_INPUT
    )
    assert json.loads(capsys.readouterr().err)["error"]["code"] == "bad_locations"


def test_describe_info_refuses_a_file_it_would_ignore(capsys):
    assert cli.main(["describe", "info", str(ONE_DAY)]) == cli.EXIT_USAGE


def test_describe_points_without_a_match_exits_1_unless_strict(cities, capsys):
    base = [
        "describe",
        "points",
        str(ONE_DAY),
        "--where",
        "variable=nosuch",
        "--locations",
        str(cities),
    ]
    assert cli.main(base) == cli.EXIT_ERROR
    assert cli.main([*base, "--strict"]) == cli.EXIT_NO_MATCH


# ---------------------------------------------------------------------------
# argparse errors follow --error-format
# ---------------------------------------------------------------------------


def test_an_argparse_error_is_json_with_error_format_json(capsys):
    with pytest.raises(SystemExit) as raised:
        cli.main(["--error-format", "json", "convert", str(ONE_DAY), "--bogus"])

    assert raised.value.code == cli.EXIT_USAGE
    error = json.loads(capsys.readouterr().err)["error"]
    assert error["code"] == "usage"
    assert "--bogus" in error["message"]


def test_an_argparse_error_is_text_by_default(capsys):
    with pytest.raises(SystemExit) as raised:
        cli.main(["convert", str(ONE_DAY), "--bogus"])

    assert raised.value.code == cli.EXIT_USAGE
    assert "unrecognized arguments" in capsys.readouterr().err
