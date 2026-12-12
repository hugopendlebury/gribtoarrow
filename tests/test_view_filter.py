"""The filter language of the table view: parsing, typing of literals, nulls and errors."""

import datetime as dt

import pyarrow as pa
import pyarrow.dataset as pads
import pytest

from gribtoarrow._filter import FilterError, compile_filter


@pytest.fixture()
def table():
    utc = pa.timestamp("us", "UTC")
    return pa.table(
        {
            "variable": pa.array(["t", "u", "t", "v", None]).dictionary_encode(),
            "level": pa.array([500, 850, 1000, 850, None], pa.int64()),
            "value": pa.array([1.5, 2.5, None, 4.0, 5.0]),
            "valid_time": pa.array(
                [dt.datetime(2024, 1, d) for d in (1, 2, 3, 4)] + [None], utc
            ),
            "ok": pa.array([True, False, None, True, False]),
            "name": pa.array(["Alpha", "beta", "Gamma", None, "a b"]),
            "a.b": pa.array([1, 2, 3, 4, 5], pa.int8()),
            "my col": pa.array([5, 4, 3, 2, 1]),
        }
    )


def rows(table, text):
    """The row numbers kept by the filter (a null condition keeps nothing)."""
    expression = compile_filter(text, table.schema)
    keep = (
        pads.dataset(table).to_table(columns={"keep": expression})["keep"].to_pylist()
    )
    return [i for i, flag in enumerate(keep) if flag]


def test_comparisons(table):
    assert rows(table, "level > 500") == [1, 2, 3]
    assert rows(table, "level >= 850") == [1, 2, 3]
    assert rows(table, "level < 850") == [0]
    assert rows(table, "level <= 850") == [0, 1, 3]
    assert rows(table, "level == 850") == [1, 3]
    assert rows(table, "level = 850") == [1, 3]
    assert rows(table, "level != 850") == [0, 2]


def test_precedence_and_over_or(table):
    # and binds tighter than or: level == 500 or (level == 850 and variable == "v")
    assert rows(table, 'level == 500 or level == 850 and variable == "v"') == [0, 3]
    assert rows(table, '(level == 500 or level == 850) and variable == "v"') == [3]


def test_not_and_parentheses(table):
    assert rows(table, "not level == 850") == [0, 2]
    assert rows(table, "not not level == 850") == [1, 3]
    assert rows(table, "not (level == 850 or level == 500)") == [2]
    assert rows(table, "NOT (level == 850) AND value > 1") == [0]


def test_keywords_are_case_insensitive(table):
    assert rows(table, 'level == 850 AND variable IN ("u")') == [1]
    assert rows(table, "level IS NULL") == [4]


def test_in(table):
    assert rows(table, "level in (500, 1000)") == [0, 2]
    assert rows(table, 'variable in ("u", "v")') == [1, 3]
    assert rows(table, "level in (850)") == [1, 3]
    assert rows(table, "value in (1.5, 4)") == [0, 3]


def test_is_null(table):
    assert rows(table, "level is null") == [4]
    assert rows(table, "level is not null") == [0, 1, 2, 3]
    assert rows(table, "variable is null") == [4]
    assert rows(table, "value is not null and level is not null") == [0, 1, 3]


def test_string_operators(table):
    assert rows(table, 'name contains "a"') == [0, 1, 2, 4]  # case sensitive
    assert rows(table, 'name startswith "A"') == [0]
    assert rows(table, 'name endswith "a"') == [0, 1, 2]
    assert rows(table, 'variable contains "t"') == [0, 2]  # a dictionary column


def test_string_operators_need_text(table):
    with pytest.raises(FilterError, match="text column"):
        compile_filter('level contains "5"', table.schema)


def test_backticks_and_dotted_names(table):
    assert rows(table, "`my col` > 3") == [0, 1]
    assert rows(table, "a.b >= 4") == [3, 4]
    assert rows(table, "`a.b` == 2") == [1]


def test_quotes(table):
    assert rows(table, "name == 'beta'") == [1]
    assert rows(table, 'name == "beta"') == [1]
    assert rows(table, 'name == "a b"') == [4]
    assert rows(table, r'name == "be\"ta"') == []
    assert rows(table, r"name == 'be\'ta'") == []


def test_dictionary_column_compares_as_its_values(table):
    assert rows(table, 'variable == "t"') == [0, 2]
    assert rows(table, 'variable != "t"') == [1, 3]  # the null row is not kept
    assert rows(table, 'variable > "t"') == [1, 3]


def test_timestamp_column_parses_iso_strings(table):
    assert rows(table, 'valid_time >= "2024-01-03"') == [2, 3]
    assert rows(table, 'valid_time == "2024-01-02T00:00:00"') == [1]
    assert rows(table, 'valid_time < "2024-01-02T12:00:00+00:00"') == [0, 1]
    assert rows(table, 'valid_time in ("2024-01-01", "2024-01-04")') == [0, 3]


def test_int_column_against_float_literal(table):
    assert rows(table, "level > 849.5") == [1, 2, 3]
    assert rows(table, "level == 850.0") == [1, 3]
    assert rows(table, "level == 850.5") == []
    assert rows(table, "level in (850.0, 500)") == [0, 1, 3]


def test_float_column_against_int_literal(table):
    assert rows(table, "value > 4") == [4]


def test_negative_and_exponent_numbers(table):
    assert rows(table, "level > -1") == [0, 1, 2, 3]
    assert rows(table, "value < 1e1 and value > 4.5") == [4]


def test_bool_column(table):
    assert rows(table, "ok == true") == [0, 3]
    assert rows(table, "ok == false") == [1, 4]
    assert rows(table, "ok != true") == [1, 4]
    assert rows(table, "not ok == true") == [1, 4]
    assert rows(table, "ok is null") == [2]


def test_nulls_are_excluded_by_comparisons(table):
    assert rows(table, "level > 1") == [0, 1, 2, 3]
    assert rows(table, "level != 500") == [1, 2, 3]
    assert rows(table, "value >= 0") == [0, 1, 3, 4]


def test_free_text_matches_any_text_column_ignoring_case(table):
    assert rows(table, "ALPHA") == [0]
    assert rows(table, "gam") == [2]
    assert rows(table, "  t  ") == [0, 1, 2]  # the variable t (rows 0 and 2) and "beta"
    assert rows(table, "a b") == [4]
    assert rows(table, "no such text") == []


def test_free_text_needs_a_text_column():
    with pytest.raises(FilterError, match="text column"):
        compile_filter("abc", pa.schema([("x", pa.int64())]))


def test_free_text_with_odd_characters(table):
    assert rows(table, "gamma/x") == []


def test_unknown_column_suggests_the_closest(table):
    with pytest.raises(FilterError) as info:
        compile_filter("levl > 3", table.schema)
    assert "unknown column 'levl'" in str(info.value)
    assert "did you mean 'level'?" in str(info.value)
    assert info.value.position == 0


def test_unknown_column_with_a_different_case(table):
    with pytest.raises(FilterError, match="did you mean 'level'"):
        compile_filter("LEVEL > 3", table.schema)


def test_unknown_column_without_a_suggestion(table):
    with pytest.raises(FilterError) as info:
        compile_filter("zzzzzz == 1", table.schema)
    assert "did you mean" not in str(info.value)


def test_error_positions(table):
    with pytest.raises(FilterError) as info:
        compile_filter("level > 3 and levl > 3", table.schema)
    assert info.value.position == 14


def test_missing_value(table):
    with pytest.raises(FilterError) as info:
        compile_filter("level >", table.schema)
    assert info.value.position == 7
    assert "expected a value" in str(info.value)


def test_uncastable_literal(table):
    with pytest.raises(FilterError) as info:
        compile_filter('level > "abc"', table.schema)
    assert info.value.position == 8
    with pytest.raises(FilterError):
        compile_filter('valid_time > "yesterday"', table.schema)


def test_unclosed_string(table):
    with pytest.raises(FilterError, match="unclosed string"):
        compile_filter('name == "abc', table.schema)


def test_unclosed_backtick(table):
    with pytest.raises(FilterError, match="back-quote"):
        compile_filter("`my col > 3", table.schema)


def test_empty_in_list_is_an_error(table):
    with pytest.raises(FilterError, match="at least one"):
        compile_filter("level in ()", table.schema)


def test_in_needs_a_closing_parenthesis(table):
    with pytest.raises(FilterError):
        compile_filter("level in (1, 2", table.schema)
    with pytest.raises(FilterError):
        compile_filter("level in 1", table.schema)


def test_unbalanced_parentheses(table):
    with pytest.raises(FilterError):
        compile_filter("(level > 3", table.schema)
    with pytest.raises(FilterError):
        compile_filter("level > 3)", table.schema)


def test_trailing_garbage_and_missing_operator(table):
    with pytest.raises(FilterError):
        compile_filter("level > 3 level", table.schema)
    with pytest.raises(FilterError):
        compile_filter("level and value > 1", table.schema)


def test_comparing_two_columns_is_not_supported(table):
    with pytest.raises(FilterError, match="expected a value"):
        compile_filter("level > value", table.schema)


def test_python_is_never_evaluated(table):
    for text in (
        "__import__('os')",
        "__import__('os').system('true') == 1",
        "level > 3; 1",
        "[1, 2]",
    ):
        with pytest.raises(FilterError):
            compile_filter(text, table.schema)


def test_empty_filter_is_an_error(table):
    with pytest.raises(FilterError):
        compile_filter("   ", table.schema)


def test_filter_error_is_a_value_error():
    assert issubclass(FilterError, ValueError)
    error = FilterError("bad", 3)
    assert error.position == 3
    assert "3" in str(error)
