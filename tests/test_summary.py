"""The header-only summary (`gribtoarrow/_summary.py`): each diagnostic rule on hand-built records, the summary of the
test files, the text / HTML formatting, the reader hooks (repr, summary, where, partial iteration, memory, Zarr), the
absence of optional imports, and the `gribtoarrow summary` command."""

import dataclasses
import datetime
import json
import subprocess
import sys
from pathlib import Path

import pytest

import gribtoarrow
from gribtoarrow import _core, cli
from gribtoarrow import _summary as summary_module
from gribtoarrow._reader import _BaseReader
from gribtoarrow._summary import (
    _RULES,
    Diagnostic,
    MessageRecord,
    _check_accumulated_and_rate,
    _check_accumulated_only,
    _check_duplicate_messages,
    _check_missing_steps,
    _check_mixed_centres,
    _check_mixed_editions,
    _check_mixed_reference_times,
    _check_mixed_step_types,
    _check_mixed_step_units,
    _check_multiple_grids,
    _check_naming_aliases,
    _check_ragged_parameters,
    _check_unnamed_parameters,
    _grid_rows,
    _truncate,
    summarize,
)
from gribtoarrow._zarr import ZarrReader

TESTS = Path(__file__).resolve().parent
MULTI = str(TESTS / "multi_version_multi_grids.grib")
NORWAY = str(TESTS / "norway.grb")
ONE_DAY = str(TESTS / "ecmwfaifs0h.grib")
LAMBERT = str(TESTS / "lambert_mixed_regular.grib")
MISSING = TESTS / "does_not_exist.grib"
STORES = TESTS / "data" / "zarr" / "stores"

REF = datetime.datetime(2024, 3, 17, 18)
REF_LATER = REF + datetime.timedelta(hours=6)


def rec(**kw) -> MessageRecord:
    """A 2 m temperature message on a 4 x 3 grid, unless the keywords say otherwise."""
    base = dict(
        edition=2,
        centre="ecmf",
        short_name="2t",
        name="2 metre temperature",
        param_id=167,
        units="K",
        level_type="heightAboveGround",
        level=2.0,
        step=0,
        step_type="instant",
        step_units=1,
        reference_time=REF,
        valid_time=REF,
        grid_id="grid-a",
        grid_type="regular_ll",
        ni=4,
        nj=3,
    )
    base.update(kw)
    return MessageRecord(**base)


def labels_of(records):
    return _grid_rows(records)[1]


# ---------------------------------------------------------------------------------------------------------------------
# 1. every rule, on records built by hand: one case that triggers it, one that does not
# ---------------------------------------------------------------------------------------------------------------------

RULE_CASES = [
    pytest.param(
        _check_mixed_editions,
        "mixed_editions",
        "warning",
        [rec(edition=1), rec(edition=2, step=3)],
        [rec(edition=2), rec(edition=2, step=3)],
        id="mixed_editions",
    ),
    pytest.param(
        _check_multiple_grids,
        "multiple_grids",
        "warning",
        [rec(grid_id="grid-a"), rec(grid_id="grid-b", short_name="10u")],
        [rec(grid_id="grid-a"), rec(grid_id="grid-a", short_name="10u")],
        id="multiple_grids",
    ),
    pytest.param(
        _check_mixed_centres,
        "mixed_centres",
        "warning",
        [rec(centre="ecmf"), rec(centre="kwbc", step=3)],
        [rec(centre="ecmf"), rec(centre="ecmf", step=3)],
        id="mixed_centres",
    ),
    pytest.param(
        _check_mixed_step_units,
        "mixed_step_units",
        "warning",
        [rec(step_units=1), rec(step_units=0, step=3)],
        [rec(step_units=1), rec(step_units=1, step=3)],
        id="mixed_step_units",
    ),
    pytest.param(
        _check_duplicate_messages,
        "duplicate_messages",
        "warning",
        [rec(), rec()],
        [rec(), rec(step=3)],
        id="duplicate_messages",
    ),
    pytest.param(
        _check_unnamed_parameters,
        "unnamed_parameters",
        "warning",
        [rec(short_name=None, name=None, param_id=0)],
        [rec()],
        id="unnamed_parameters",
    ),
    pytest.param(
        _check_accumulated_and_rate,
        "accumulated_and_rate",
        "warning",
        [rec(short_name="tp", step_type="accum"), rec(short_name="tprate", step=3)],
        [rec(short_name="tp", step_type="accum")],
        id="accumulated_and_rate",
    ),
    pytest.param(
        _check_naming_aliases,
        "naming_aliases",
        "note",
        [rec(short_name="2t"), rec(short_name="t2m", step=3)],
        [rec(short_name="2t"), rec(short_name="10u", step=3)],
        id="naming_aliases",
    ),
    pytest.param(
        _check_accumulated_only,
        "accumulated_only",
        "note",
        [rec(short_name="tp", step_type="accum")],
        [rec(short_name="2t", step_type="instant")],
        id="accumulated_only",
    ),
    pytest.param(
        _check_missing_steps,
        "missing_steps",
        "note",
        [rec(step=0), rec(step=3), rec(step=4)],
        [rec(step=0), rec(step=3), rec(step=6)],
        id="missing_steps",
    ),
    pytest.param(
        _check_ragged_parameters,
        "ragged_parameters",
        "note",
        [
            rec(step=0),
            rec(step=3),
            rec(step=6),
            rec(short_name="10u", name=None, units=None, step=0),
        ],
        [
            rec(step=0),
            rec(step=3),
            rec(short_name="10u", name=None, units=None, step=0),
            rec(short_name="10u", name=None, units=None, step=3),
        ],
        id="ragged_parameters",
    ),
    pytest.param(
        _check_mixed_step_types,
        "mixed_step_types",
        "note",
        [
            rec(short_name="tp", name=None, step_type="accum"),
            rec(short_name="tp", name=None, step_type="instant", step=3),
        ],
        [
            rec(short_name="tp", name=None, step_type="accum"),
            rec(short_name="tp", name=None, step_type="accum", step=3),
        ],
        id="mixed_step_types",
    ),
    pytest.param(
        _check_mixed_reference_times,
        "mixed_reference_times",
        "note",
        [rec(reference_time=REF), rec(reference_time=REF_LATER, valid_time=REF_LATER)],
        [rec(reference_time=REF), rec(reference_time=REF, step=3)],
        id="mixed_reference_times",
    ),
]


@pytest.mark.parametrize("rule, code, severity, trigger, quiet", RULE_CASES)
def test_rule_reports_its_diagnostic(rule, code, severity, trigger, quiet):
    found = rule(trigger, labels_of(trigger))

    assert [(d.code, d.severity) for d in found] == [(code, severity)]
    assert found[0].message


@pytest.mark.parametrize("rule, code, severity, trigger, quiet", RULE_CASES)
def test_rule_is_silent_when_the_problem_is_absent(
    rule, code, severity, trigger, quiet
):
    assert rule(quiet, labels_of(quiet)) == []


def test_every_rule_in_the_rule_list_has_cases():
    assert {rule.__name__ for rule in _RULES} == {
        case.values[0].__name__ for case in RULE_CASES
    }


def test_summarize_puts_warnings_before_notes():
    records = [rec(edition=1), rec(edition=2, step=3), rec(short_name="t2m", step=6)]

    codes = [(d.severity, d.code) for d in summarize("x", records).diagnostics]

    assert codes[0] == ("warning", "mixed_editions")
    assert codes.index(("note", "naming_aliases")) > codes.index(
        ("warning", "mixed_editions")
    )


# ---------------------------------------------------------------------------------------------------------------------
# 2. the summary of the test files
# ---------------------------------------------------------------------------------------------------------------------


def codes(summary, severity=None):
    return {
        d.code
        for d in summary.diagnostics
        if severity is None or d.severity == severity
    }


def test_multi_version_multi_grids_file():
    s = gribtoarrow.summarize(MULTI)

    assert s.n_messages == 12
    assert s.editions == {1: 6, 2: 6}
    assert codes(s, "warning") == {
        "mixed_editions",
        "multiple_grids",
        "duplicate_messages",
    }
    assert codes(s, "note") == set()


def test_norway_file():
    s = gribtoarrow.summarize(NORWAY)

    assert s.n_messages == 510
    assert codes(s, "warning") == {"multiple_grids", "unnamed_parameters"}
    assert codes(s, "note") == {"mixed_reference_times"}


def test_ecmwfaifs0h_has_no_diagnostics():
    s = gribtoarrow.summarize(ONE_DAY)

    assert s.n_messages == 1
    assert s.diagnostics == []
    assert s.warnings == []


def test_lambert_mixed_regular_has_mixed_centres():
    s = gribtoarrow.summarize(LAMBERT)

    assert "mixed_centres" in codes(s, "warning")
    assert s.centres == {"ecmf": 4, "kwbc": 3}


# ---------------------------------------------------------------------------------------------------------------------
# 3. formatting
# ---------------------------------------------------------------------------------------------------------------------


def full_records(steps=range(3)):
    return [
        rec(step=step, valid_time=REF + datetime.timedelta(hours=step))
        for step in steps
    ] + [
        rec(
            short_name="10u",
            name=None,
            units="m s**-1",
            edition=1,
            level_type="heightAboveGround",
            level=10.0,
            grid_id="grid-b",
            step=0,
        )
    ]


def test_text_has_the_section_headings():
    text = str(summarize("x.grib", full_records(), title="T"))

    assert text.splitlines()[0].startswith("T: ")
    for heading in ("Parameters:", "Levels:", "Times:", "Grids:", "Diagnostics:"):
        assert heading in text


def test_empty_sections_are_left_out():
    minimal = [MessageRecord(short_name="2t")]

    text = summarize("x.grib", minimal).format()

    assert "Parameters:" in text
    for heading in ("Levels:", "Times:", "Grids:", "Diagnostics:"):
        assert heading not in text


def test_hide_removes_a_section():
    text = summarize("x.grib", full_records(), hide=("levels",)).format()

    assert "Levels:" not in text
    assert "Parameters:" in text


def test_long_lists_are_truncated_by_max_items():
    records = [rec(step=step) for step in range(20)]
    s = summarize("x.grib", records)

    assert "steps h: 0, 1 ... 19 (20)" in s.format(max_items=3)
    assert "steps h: 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 ... 19 (20)" in s.format()


def test_truncate_keeps_short_lists_whole():
    assert _truncate(["a", "b"], 3) == "a, b"
    assert _truncate(["a", "b", "c", "d"], 3) == "a, b ... d (4)"


def test_parameter_list_is_cut_at_twice_max_items():
    names = ["aa", "bb", "cc", "dd", "ee"]
    records = [rec(short_name=n, name=None, units=None) for n in names]

    text = summarize("x.grib", records).format(max_items=2)

    assert "  aa (" in text and "  dd (" in text
    assert "  ee (" not in text
    assert "... 1 more (5 parameters)" in text


def test_html_escapes_names():
    records = [rec(name="<script>alert(1)</script>")]

    html_text = summarize("x.grib", records)._repr_html_()

    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html_text
    assert "<script>" not in html_text
    # the text report keeps the name as it is
    assert "<script>alert(1)</script>" in str(summarize("x.grib", records))


def test_html_has_the_headings_as_bold_titles():
    html_text = summarize("x.grib", full_records())._repr_html_()

    assert html_text.startswith("<div>")
    assert "<b>Parameters</b>" in html_text
    assert "<b>Diagnostics</b>" in html_text


def test_diagnostics_are_capped_in_the_repr_with_a_more_line():
    base = summarize("x.grib", [])
    crowded = dataclasses.replace(
        base,
        diagnostics=[Diagnostic("note", "test", f"message {i}") for i in range(13)],
    )

    text = crowded.format()

    assert "  note: message 9" in text
    assert "  note: message 10" not in text
    assert "  +3 more (see summary().diagnostics)" in text
    assert "+3 more" in crowded._repr_html_()


def test_to_dict_and_to_tables_are_plain_and_complete():
    s = summarize("x.grib", full_records(), title="T")

    data = s.to_dict()
    tables = s.to_tables()

    assert set(data) >= {
        "source",
        "n_messages",
        "editions",
        "centres",
        "parameters",
        "levels",
        "times",
        "grids",
        "diagnostics",
        "title",
    }
    assert "hide" not in data and "noun" not in data
    json.dumps(data)  # no datetimes or other non-JSON values left
    assert set(tables) == {"parameters", "levels", "grids", "diagnostics"}
    assert tables["parameters"].num_rows == len(s.parameters)
    assert tables["diagnostics"].num_rows == len(s.diagnostics)


def test_warnings_property_keeps_only_warnings():
    s = summarize(
        "x.grib",
        [rec(edition=1), rec(edition=2, step=3), rec(short_name="t2m", step=6)],
    )

    assert {d.code for d in s.warnings} == {"mixed_editions"}


# ---------------------------------------------------------------------------------------------------------------------
# 4. the reader hooks
# ---------------------------------------------------------------------------------------------------------------------


def test_repr_of_a_grib_reader_starts_with_its_class_and_path():
    text = repr(gribtoarrow.open(MULTI))

    assert text.startswith(f"GribReader({MULTI!r}): 12 messages")
    assert "Diagnostics:" in text


def test_repr_html_of_a_grib_reader_is_a_div():
    html_text = gribtoarrow.open(MULTI)._repr_html_()

    assert html_text.startswith("<div>")
    assert "12 messages" in html_text


def test_where_narrows_the_summary_and_the_repr():
    reader = gribtoarrow.open(MULTI).where(variable="10u")

    assert reader.summary().n_messages == 6
    assert "6 messages" in repr(reader)
    assert [m.get_short_name() for m in reader] == ["10u"] * 6


def test_summary_is_cached_until_where_changes_the_filter():
    reader = gribtoarrow.open(MULTI)
    whole = reader.summary()

    assert reader.summary() is whole
    narrowed = reader.where(variable="10u").summary()

    assert narrowed.n_messages == 6
    assert (
        reader.summary().n_messages == 6
    )  # the reader is now narrowed too; the cache follows the filter


def test_partially_iterated_reader_still_counts_every_message():
    reader = gribtoarrow.open(MULTI)
    iterator = iter(reader)
    first = [next(iterator), next(iterator)]

    assert "12 messages" in repr(reader)
    rest = list(iterator)

    fresh = [(m.get_short_name(), m.get_step()) for m in gribtoarrow.open(MULTI)]
    seen = [(m.get_short_name(), m.get_step()) for m in first + rest]
    assert len(rest) == 10
    assert seen == fresh


def test_summary_of_a_partially_iterated_reader_is_not_disturbed():
    reader = gribtoarrow.open(MULTI)
    iterator = iter(reader)
    next(iterator)

    assert reader.summary().n_messages == 12
    assert len(list(iterator)) == 11


def test_repr_never_raises(monkeypatch):
    def broken(*args, **kwargs):
        raise RuntimeError("boom")

    monkeypatch.setattr(summary_module, "inventory", broken)
    reader = gribtoarrow.open(MULTI)

    text = repr(reader)

    assert text.startswith("<GribReader(")
    assert "call .summary() to list its contents" in text
    assert reader._repr_html_() is None


def test_repr_gives_up_past_the_limit_and_summary_still_works(monkeypatch):
    monkeypatch.setattr(_BaseReader, "_SUMMARY_REPR_LIMIT", 5)
    reader = gribtoarrow.open(MULTI)

    assert "call .summary() to list its contents" in repr(reader)
    assert reader._repr_html_() is None
    assert reader.summary().n_messages == 12


def test_over_limit_reader_scans_only_on_the_first_repr(monkeypatch):
    monkeypatch.setattr(_BaseReader, "_SUMMARY_REPR_LIMIT", 5)
    calls = []
    real = summary_module.inventory

    def counting(*args, **kwargs):
        calls.append(1)
        return real(*args, **kwargs)

    monkeypatch.setattr(summary_module, "inventory", counting)
    reader = gribtoarrow.open(MULTI)

    repr(reader)
    repr(reader)
    reader._repr_html_()

    assert len(calls) == 1
    # a different where state is scanned afresh
    reader.where(variable="10u")
    repr(reader)
    assert len(calls) == 2


def test_repr_of_a_summary_is_the_text_report():
    summary = gribtoarrow.summarize(MULTI)

    assert repr(summary) == summary.format() == str(summary)


def test_repr_within_the_limit_shows_the_summary(monkeypatch):
    monkeypatch.setattr(_BaseReader, "_SUMMARY_REPR_LIMIT", 12)

    assert "12 messages" in repr(gribtoarrow.open(MULTI))


def test_in_memory_reader_has_a_plain_repr_and_a_working_summary():
    data = Path(NORWAY).read_bytes()
    reader = gribtoarrow.GribReader.from_bytes(data)

    assert repr(reader).startswith("<GribReader(<memory>)")
    assert reader._repr_html_() is None

    assert reader.summary().n_messages == 510
    # the scan rewinds the in-memory reader, which stays repeatable: a full iteration still follows
    assert sum(1 for _ in reader) == 510


def test_summary_of_an_in_memory_reader_while_iterating_raises():
    reader = gribtoarrow.GribReader.from_bytes(Path(ONE_DAY).read_bytes())
    iterator = iter(reader)
    next(iterator)

    # the repr never raises: it shows the plain form instead
    assert repr(reader).startswith("<GribReader(<memory>)")
    with pytest.raises(RuntimeError, match="while it is being iterated"):
        reader.summary()


@pytest.mark.skipif(
    not hasattr(_core, "ZarrArray"), reason="built without Zarr support"
)
def test_zarr_reader_repr_has_fields_and_no_editions():
    store = STORES / "era5_like_v2.zarr"
    reader = ZarrReader(store)

    text = repr(reader)

    assert text.startswith("<ZarrReader ")
    assert "8 fields" in text
    assert "Parameters:" in text
    assert "GRIB" not in text
    assert "centre" not in text


def test_summarize_accepts_a_reader_and_applies_its_filters():
    reader = gribtoarrow.open(MULTI).where(variable="tprate")

    assert gribtoarrow.summarize(reader).n_messages == 6


# ---------------------------------------------------------------------------------------------------------------------
# 5. no optional imports
# ---------------------------------------------------------------------------------------------------------------------


def test_summarize_needs_no_optional_packages(tmp_path):
    code = (
        "import sys\n"
        "sys.modules['textual'] = None\n"
        "sys.modules['anywidget'] = None\n"
        "import gribtoarrow\n"
        f"print(repr(gribtoarrow.summarize({NORWAY!r})))\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=False,
        # run away from the source tree so the installed package is imported, not ./gribtoarrow
        cwd=tmp_path,
    )

    assert result.returncode == 0, result.stderr
    # repr of a Summary is the text report
    assert "510 messages" in result.stdout
    assert "n_messages=" not in result.stdout


# ---------------------------------------------------------------------------------------------------------------------
# 6. the command
# ---------------------------------------------------------------------------------------------------------------------


def test_cli_text_has_the_headings(capsys):
    assert cli.main(["summary", MULTI]) == 0

    out = capsys.readouterr().out
    for heading in ("Parameters:", "Grids:", "Diagnostics:"):
        assert heading in out
    assert "warning: messages of different GRIB editions" in out


def test_cli_json_has_the_expected_keys(capsys):
    assert cli.main(["summary", MULTI, "-f", "json"]) == 0

    data = json.loads(capsys.readouterr().out)
    assert data["n_messages"] == 12
    assert data["editions"] == {"1": 6, "2": 6}
    assert {
        "source",
        "n_messages",
        "editions",
        "centres",
        "parameters",
        "levels",
        "times",
        "grids",
        "diagnostics",
    } <= set(data)
    assert {d["code"] for d in data["diagnostics"]} >= {
        "mixed_editions",
        "multiple_grids",
    }


def test_cli_json_is_a_list_for_several_files(capsys):
    assert cli.main(["summary", ONE_DAY, MULTI, "-f", "json"]) == 0

    data = json.loads(capsys.readouterr().out)
    assert [entry["n_messages"] for entry in data] == [1, 12]


def test_fail_on_warning_exits_5_with_warnings(capsys):
    assert cli.main(["summary", MULTI, "--fail-on-warning"]) == cli.EXIT_WARNING
    capsys.readouterr()


def test_fail_on_warning_exits_0_without_warnings(capsys):
    assert cli.main(["summary", ONE_DAY, "--fail-on-warning"]) == cli.EXIT_OK
    capsys.readouterr()


def test_a_missing_file_gives_the_missing_file_exit_code(capsys):
    assert cli.main(["summary", str(MISSING)]) == cli.EXIT_INPUT
    assert f"no such file: {MISSING}" in capsys.readouterr().err


def test_where_narrows_the_cli_summary(capsys):
    assert cli.main(["summary", MULTI, "--where", "variable=10u", "-f", "json"]) == 0

    data = json.loads(capsys.readouterr().out)
    assert data["n_messages"] == 6
    assert [p["short_name"] for p in data["parameters"]] == ["10u"]
