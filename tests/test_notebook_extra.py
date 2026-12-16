"""Gap tests for the notebook table widget: column types, empty and zero-match views, garbage in the comm and trait
messages, the sort and column edge cases of `TableView`, and reader keyword arguments. The browser side (a real
JupyterLab) is checked by scripts/notebook_smoke.py, not here. Widget tests skip where anywidget is not installed."""

import datetime
import math
from pathlib import Path

import pyarrow as pa
import pytest

import gribtoarrow
from gribtoarrow import GribReader, TableView, _notebook
from gribtoarrow._filter import FilterError

HERE = Path(__file__).resolve().parent


def small_table():
    return pa.table(
        {
            "variable": pa.array(["t", "u", "t", "v", "u", "t"]).dictionary_encode(),
            "level": pa.array([500, 850, 1000, 850, 200, 300], pa.int64()),
            "value": pa.array([1.5, None, 3.5, 4.0, 5.0, 0.5]),
        }
    )


def odd_types_table():
    return pa.table(
        {
            "ts": pa.array(
                [datetime.datetime(2024, 1, 1, 12, 0, 0), None], pa.timestamp("us")
            ),
            "nothing": pa.array([None, None], pa.null()),
            "items": pa.array([[1, 2], None], pa.list_(pa.int32())),
            "blob": pa.array([b"\x00\xff", b"ab"], pa.binary()),
            "record": pa.array(
                [{"a": 1, "b": "x"}, None],
                pa.struct([("a", pa.int64()), ("b", pa.string())]),
            ),
            "html": pa.array(["<b>&amp;</b>", "x\ny"]),
        }
    )


@pytest.fixture()
def anywidget():
    return pytest.importorskip("anywidget")


@pytest.fixture()
def sent(monkeypatch, anywidget):
    messages = []
    monkeypatch.setattr(
        _notebook._build(),
        "send",
        lambda self, content, buffers=None: messages.append(content),
    )
    return messages


def ask(widget, start, stop, request=1, **extra):
    content = {"type": "rows", "start": start, "stop": stop, "request": request}
    content.update(extra)
    widget._on_message(widget, content, [])


# ---- column types (no anywidget needed) -----------------------------------------------------------------------------


def test_cells_of_timestamp_null_list_binary_and_struct_columns():
    view = TableView(odd_types_table())
    first, second = view.cells(0, 2)
    assert first[:5] == [
        "2024-01-01 12:00:00",
        "null",
        "[1, 2]",
        "00ff",
        "{'a': 1, 'b': 'x'}",
    ]
    assert second[:5] == ["null", "null", "null", "6162", "null"]
    assert second[5] == "x y"  # a newline is shown as a space


def test_static_html_escapes_the_values():
    html = TableView(odd_types_table())._repr_html_()
    assert "&lt;b&gt;&amp;amp;&lt;/b&gt;" in html
    assert "<b>" not in html
    assert "list&lt;item: int32&gt;" in html


def test_sorting_by_timestamp_and_binary_works():
    view = TableView(odd_types_table())
    assert view.sorted("ts", descending=True).cells(0, 1)[0][0] == "2024-01-01 12:00:00"
    assert view.sorted("blob").cells(0, 1)[0][3] == "00ff"  # b"\x00\xff" < b"ab"


def test_sorting_a_list_column_is_an_arrow_error_not_a_silent_order():
    with pytest.raises(TypeError, match="Sorting not supported"):
        TableView(odd_types_table()).sorted("items")


def test_a_filter_on_a_null_column_is_a_filter_error():
    with pytest.raises(FilterError):
        TableView(odd_types_table(), filter="nothing > 1")


def test_free_text_filter_only_looks_at_string_columns():
    assert TableView(odd_types_table(), filter="x").num_rows == 1  # the html column
    assert TableView(odd_types_table(), filter="ab").num_rows == 0  # a binary value


def test_widget_shows_the_odd_types(anywidget):
    widget = gribtoarrow.table_widget(odd_types_table())
    assert widget.types[0] == "timestamp[us]" and widget.types[1] == "null"
    assert widget.view.cells(0, 1)[0][2] == "[1, 2]"


# ---- empty and zero-match views -------------------------------------------------------------------------------------


def test_an_empty_table_widget(sent, anywidget):
    empty = pa.table({"a": pa.array([], pa.int64()), "b": pa.array([], pa.string())})
    widget = gribtoarrow.table_widget(empty)
    assert (widget.num_rows, widget.total_rows) == (0, 0)
    assert widget.description == "0 rows, 2 columns"
    ask(widget, 0, 100)
    assert sent[-1]["cells"] == [] and sent[-1]["start"] == 0
    bundle = widget._repr_mimebundle_()
    assert "<tbody></tbody>" in bundle["text/html"]


def test_sorting_and_hiding_in_an_empty_view(anywidget):
    empty = pa.table({"a": pa.array([], pa.int64()), "b": pa.array([], pa.string())})
    widget = gribtoarrow.table_widget(empty)
    widget.sort = [["a", "descending"]]
    widget.visible_columns = ["b"]
    assert widget.error == "" and widget.num_rows == 0 and widget.columns == ["b"]


def test_a_filter_that_matches_nothing(sent, anywidget):
    widget = gribtoarrow.table_widget(small_table())
    widget.filter = "level > 99999"
    assert widget.num_rows == 0 and widget.total_rows == 6
    assert widget.description.startswith("0 rows of 6, 3 columns; filter: level > 99999")
    ask(widget, 0, 10)
    assert sent[-1]["cells"] == []
    widget.sort = [["value", "ascending"]]  # sorting an empty view is fine
    assert widget.error == "" and widget.num_rows == 0
    assert "<td>" not in widget._repr_mimebundle_()["text/html"]
    widget.filter = ""
    assert widget.num_rows == 6


def test_a_good_sort_after_a_bad_filter_keeps_the_last_good_filter(anywidget):
    widget = gribtoarrow.table_widget(small_table(), filter="level > 500")
    widget.filter = "level >"
    widget.sort = [["level", "ascending"]]
    assert widget.error == "" and widget.num_rows == 3
    assert widget.view.filter_text == "level > 500"


# ---- garbage in the messages (the comm handler must not raise) ------------------------------------------------------


@pytest.mark.parametrize(
    "content",
    [
        {"type": "rows", "start": 1.7, "stop": 3.9, "request": 1},
        {"type": "rows", "start": "1", "stop": "3", "request": 1},
        {"type": "rows", "start": 1, "stop": 3, "request": 1, "version": -7},
        {"type": "rows", "start": 1, "stop": 3, "request": {"any": "thing"}},
        {"type": "rows", "start": float("nan"), "stop": 3, "request": 1},
        {"type": "rows", "start": None, "stop": 3, "request": 1},
        {"type": "rows", "start": [1], "stop": 3, "request": 1},
        {"type": "rows", "start": 1, "stop": 3},
        {"type": "rows", "start": -(10**30), "stop": 10**30, "request": 1},
        {"type": "rows", "start": 1, "stop": 3, "request": 1},
    ],
    ids=[
        "floats",
        "numeric strings",
        "stale version",
        "request as a dict",
        "nan start",
        "none start",
        "list start",
        "no request",
        "huge range",
        "plain",
    ],
)
def test_odd_rows_messages_do_not_raise(sent, anywidget, content):
    widget = gribtoarrow.table_widget(small_table())
    widget._on_message(widget, content, [])  # must not raise
    assert len(sent) <= 1


def test_a_rows_reply_echoes_the_request_and_the_current_version(sent, anywidget):
    widget = gribtoarrow.table_widget(small_table())
    widget.filter = "level > 300"
    ask(widget, 0, 2, request={"id": 9}, version=1)  # the browser's own fields are not trusted
    assert sent[-1]["request"] == {"id": 9}
    assert sent[-1]["version"] == widget.version
    assert sent[-1]["cells"][0][1] == "500"


def test_reversed_and_negative_ranges_are_empty_or_clamped(sent, anywidget):
    widget = gribtoarrow.table_widget(small_table())
    ask(widget, 5, 2)
    assert sent[-1]["cells"] == [] and sent[-1]["start"] == 5
    ask(widget, -(10**9), 2)
    assert sent[-1]["start"] == 0 and len(sent[-1]["cells"]) == 2


# ---- garbage in the traits and arguments ----------------------------------------------------------------------------


@pytest.mark.parametrize("value", [5, None, "level", [[1, 2]]])
def test_a_garbage_sort_trait_is_refused_and_the_view_stays(anywidget, value):
    from traitlets import TraitError

    widget = gribtoarrow.table_widget(small_table(), sort=[("level", "ascending")])
    version = widget.version
    with pytest.raises(TraitError):
        widget.sort = value
    assert widget.version == version
    assert widget.view.sort_keys == (("level", "ascending"),)


def test_a_sort_key_without_a_direction_sets_the_error_and_reverts(anywidget):
    widget = gribtoarrow.table_widget(small_table(), sort=[("level", "ascending")])
    version = widget.version
    widget.sort = [["level"]]
    assert widget.error != ""
    assert widget.sort == [["level", "ascending"]] and widget.version == version


@pytest.mark.xfail(
    strict=True,
    raises=OverflowError,
    reason="_notebook.py _on_message: int(math.inf) raises OverflowError, which the handler does not catch",
)
def test_an_infinite_stop_is_ignored_not_raised(sent, anywidget):
    widget = gribtoarrow.table_widget(small_table())
    widget._on_message(
        widget, {"type": "rows", "start": 0, "stop": math.inf, "request": 1}, []
    )
    assert len(sent) == 1 and len(sent[0]["cells"]) == 6


@pytest.mark.xfail(
    strict=True,
    reason="_notebook.py _apply: only FilterError and ValueError are caught, so pyarrow's ArrowTypeError for a list column escapes the trait handler",
)
def test_a_header_sort_on_a_list_column_sets_the_error(anywidget):
    widget = gribtoarrow.table_widget(odd_types_table())
    widget.sort = [["items", "ascending"]]
    assert widget.error != ""
    assert widget.sort == [] and widget.num_rows == 2


@pytest.mark.parametrize("value", [None, 5])
def test_a_garbage_visible_columns_trait_is_refused(anywidget, value):
    from traitlets import TraitError

    widget = gribtoarrow.table_widget(small_table())
    with pytest.raises(TraitError):
        widget.visible_columns = value
    assert widget.columns == ["variable", "level", "value"]


def test_a_garbage_filter_trait_is_refused(anywidget):
    from traitlets import TraitError

    widget = gribtoarrow.table_widget(small_table())
    with pytest.raises(TraitError):
        widget.filter = 5
    assert widget.filter == ""


@pytest.mark.parametrize(
    "kwargs, error",
    [
        ({"sort": 5}, TypeError),
        ({"sort": ["level"]}, ValueError),
        ({"filter": 5}, AttributeError),
        ({"columns": [1]}, Exception),
    ],
    ids=["sort not iterable", "sort without a direction", "filter not text", "columns not names"],
)
def test_garbage_arguments_raise_a_clear_error(anywidget, kwargs, error):
    with pytest.raises(error):
        gribtoarrow.table_widget(small_table(), **kwargs)


def test_a_table_widget_needs_table_like_data(anywidget):
    with pytest.raises(TypeError, match="cannot make a table view"):
        gribtoarrow.table_widget(5)
    with pytest.raises(TypeError):
        gribtoarrow.table_widget("data.parquet")


@pytest.mark.parametrize(
    "page_rows, expected",
    [(None, 15), (0, 1), (-3, 1), (40, 40)],
)
def test_page_rows(anywidget, page_rows, expected):
    assert gribtoarrow.table_widget(small_table(), page_rows=page_rows).page_rows == expected


def test_page_rows_that_is_not_a_number_raises(anywidget):
    with pytest.raises(ValueError):
        gribtoarrow.table_widget(small_table(), page_rows="x")


# ---- TableView edge cases -------------------------------------------------------------------------------------------


def test_sorted_by_an_empty_sequence_removes_the_sort():
    view = TableView(small_table()).sorted("level")
    assert view.sorted_by([]).sort_keys == ()


@pytest.mark.parametrize(
    "keys, error",
    [
        ([("level", "ascending"), ("level", "descending")], "only be a sort key once"),
        ([("level", "up")], "sort order"),
        ([("level", True)], "sort order"),
        ([("level", "ascending", "x")], "too many values"),
        ([("level",)], "not enough values"),
        ([("nope", "ascending")], "unknown column"),
    ],
)
def test_sorted_by_rejects_bad_keys(keys, error):
    with pytest.raises(ValueError, match=error):
        TableView(small_table()).sorted_by(keys)


def test_sorted_append_keeps_the_order_and_flips_in_place():
    view = TableView(small_table()).sorted("variable").sorted("level", append=True)
    assert view.sort_keys == (("variable", "ascending"), ("level", "ascending"))
    flipped = view.sorted("variable", descending=True, append=True)
    assert flipped.sort_keys == (("variable", "descending"), ("level", "ascending"))


def test_select_columns_edge_cases():
    view = TableView(small_table())
    assert view.select_columns(None).columns == ["variable", "level", "value"]
    with pytest.raises(ValueError, match="at least one"):
        view.select_columns([])
    with pytest.raises(ValueError, match="only be selected once"):
        view.select_columns(["level", "level"])
    with pytest.raises(ValueError, match="unknown column"):
        view.select_columns(["nope"])


def test_a_filter_can_use_a_hidden_column(anywidget):
    view = TableView(small_table()).select_columns(["value"])
    filtered = view.filtered("level == 850")
    assert filtered.num_rows == 2 and filtered.cells(0, 2) == [["null"], ["4"]]


def test_blank_filter_text_is_no_filter():
    assert TableView(small_table(), filter="   ").filter_text is None
    assert TableView(small_table(), filter="").num_rows == 6


def test_cells_of_a_reversed_range_are_empty():
    assert TableView(small_table()).cells(4, 2) == []


# ---- reader keyword arguments and browse ----------------------------------------------------------------------------


def test_reader_to_table_keywords_reach_the_widget(anywidget):
    reader = GribReader(str(HERE / "norway.grb"))
    kwargs = {"identity_columns": True}
    expected = reader.to_table(**kwargs)
    widget = gribtoarrow.table_widget(reader, **kwargs)
    assert widget.all_columns == expected.column_names
    assert widget.num_rows == expected.num_rows


def test_reader_to_table_keywords_are_checked(anywidget):
    reader = GribReader(str(HERE / "norway.grb"))
    with pytest.raises(TypeError, match="unexpected keyword"):
        gribtoarrow.table_widget(reader, not_a_keyword=True)


def test_browse_with_a_bad_ui_names_the_choices():
    from gribtoarrow._browse import browse

    with pytest.raises(ValueError, match="'auto', 'terminal', 'notebook'"):
        browse(small_table(), ui="bogus")
