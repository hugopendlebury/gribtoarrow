"""The notebook table widget (anywidget), driven without a kernel or a browser: traits and custom messages are
called directly. Skipped where anywidget is not installed; the grid's JavaScript helpers are tested by node."""

import shutil
import subprocess
import sys
import time
from pathlib import Path

import pyarrow as pa
import pytest

import gribtoarrow
from gribtoarrow import GribReader, TableView, _notebook, _view

HERE = Path(__file__).resolve().parent


def small_table():
    return pa.table(
        {
            "variable": pa.array(["t", "u", "t", "v", "u", "t"]).dictionary_encode(),
            "level": pa.array([500, 850, 1000, 850, 200, 300], pa.int64()),
            "value": pa.array([1.5, None, 3.5, 4.0, 5.0, 0.5]),
        }
    )


@pytest.fixture()
def anywidget():
    return pytest.importorskip("anywidget")


@pytest.fixture()
def sent(monkeypatch, anywidget):
    """Replies the widget sends (``widget.send`` is captured, there is no browser)."""
    messages = []
    monkeypatch.setattr(
        _notebook._build(),
        "send",
        lambda self, content, buffers=None: messages.append(content),
    )
    return messages


def ask(widget, start, stop, request=1):
    widget._on_message(
        widget, {"type": "rows", "start": start, "stop": stop, "request": request}, []
    )


# ---- building -------------------------------------------------------------------------------------------------------


def test_widget_from_a_table(anywidget):
    widget = gribtoarrow.table_widget(small_table())
    assert (widget.num_rows, widget.total_rows) == (6, 6)
    assert (
        widget.columns
        == widget.visible_columns
        == widget.all_columns
        == ["variable", "level", "value"]
    )
    assert widget.types == [
        "dictionary<values=string, indices=int32, ordered=0>",
        "int64",
        "double",
    ]
    assert widget.filter == "" and widget.sort == [] and widget.error == ""
    assert widget.description == "6 rows, 3 columns"
    assert isinstance(widget.view, TableView)


@pytest.mark.parametrize(
    "make",
    [
        lambda t: t,
        lambda t: t.to_batches()[0],
        lambda t: pa.RecordBatchReader.from_batches(t.schema, t.to_batches()),
        lambda t: TableView(t),
    ],
    ids=["table", "batch", "reader", "view"],
)
def test_widget_from_every_source(anywidget, make):
    widget = gribtoarrow.table_widget(make(small_table()))
    assert widget.num_rows == 6


def test_widget_from_a_stream_object(anywidget):
    class Stream:
        def __arrow_c_stream__(self, requested_schema=None):
            return small_table().__arrow_c_stream__(requested_schema)

    assert gribtoarrow.table_widget(Stream()).num_rows == 6


def test_widget_from_a_grib_reader_passes_the_keywords_on(anywidget):
    reader = GribReader(str(HERE / "norway.grb"))
    widget = gribtoarrow.table_widget(reader, columns=["Values", "shortName"])
    assert widget.columns == ["Values", "shortName"]
    assert widget.num_rows == reader.to_table().num_rows
    with pytest.raises(TypeError):
        gribtoarrow.table_widget(small_table(), h3_resolution=3)


def test_widget_from_a_table_reader(anywidget, tmp_path):
    GribReader(str(HERE / "norway.grb")).to_parquet(str(tmp_path / "p"))
    reader = gribtoarrow.open_table(tmp_path / "p")
    assert gribtoarrow.table_widget(reader).num_rows == reader.to_table().num_rows


def test_initial_columns_filter_and_sort(anywidget):
    widget = gribtoarrow.table_widget(
        small_table(),
        columns=["level", "variable"],
        filter="variable == 't'",
        sort=[("level", "descending")],
        page_rows=7,
    )
    assert widget.visible_columns == ["level", "variable"]
    assert widget.filter == "variable == 't'"
    assert widget.sort == [["level", "descending"]]
    assert widget.page_rows == 7
    assert widget.num_rows == 3
    assert widget.view.cells(0, 3) == [["1000", "t"], ["500", "t"], ["300", "t"]]


def test_a_view_keeps_its_own_state(anywidget):
    view = TableView(small_table(), filter="level > 300").sorted("level")
    widget = view.widget()
    assert widget.view is view
    assert widget.filter == "level > 300" and widget.sort == [["level", "ascending"]]
    assert widget.num_rows == 4


def test_bad_initial_state_raises(anywidget):
    with pytest.raises(gribtoarrow._filter.FilterError):
        gribtoarrow.table_widget(small_table(), filter="nonsense >")
    with pytest.raises(ValueError, match="unknown column"):
        gribtoarrow.table_widget(small_table(), columns=["nope"])
    with pytest.raises(ValueError, match="unknown column"):
        gribtoarrow.table_widget(small_table(), sort=[("nope", "ascending")])


# ---- filter ---------------------------------------------------------------------------------------------------------


def test_setting_the_filter_changes_the_view(anywidget):
    widget = gribtoarrow.table_widget(small_table())
    version = widget.version
    widget.filter = "level > 500"
    assert widget.num_rows == 3 and widget.total_rows == 6
    assert widget.version == version + 1
    assert widget.error == ""
    assert "level > 500" in widget.description and "3 rows of 6" in widget.description
    widget.filter = ""
    assert widget.num_rows == 6 and widget.version == version + 2


def test_free_text_filter(anywidget):
    widget = gribtoarrow.table_widget(small_table())
    widget.filter = "u"
    assert widget.num_rows == 2


def test_a_bad_filter_sets_the_error_and_keeps_the_view(anywidget):
    widget = gribtoarrow.table_widget(small_table(), filter="level > 500")
    version = widget.version
    widget.filter = "levl > 1"
    assert "unknown column" in widget.error and "level" in widget.error
    assert widget.num_rows == 3 and widget.version == version
    assert widget.filter == "levl > 1"  # (what the user typed stays, to be fixed)
    widget.filter = "level > 900"
    assert widget.error == "" and widget.num_rows == 1


def test_sorting_works_after_a_bad_filter(anywidget):
    widget = gribtoarrow.table_widget(small_table())
    widget.filter = "level >"
    assert widget.error
    widget.sort = [["level", "ascending"]]
    assert widget.error == "" and widget.view.cells(0, 1) == [["u", "200", "5"]]


# ---- sort and columns -----------------------------------------------------------------------------------------------


def test_sort_matches_the_view(anywidget):
    widget = gribtoarrow.table_widget(small_table())
    widget.sort = [["value", "descending"]]
    expected = TableView(small_table()).sorted("value", descending=True)
    assert widget.view.cells(0, 6) == expected.cells(0, 6)
    assert widget.view.cells(5, 6) == [["u", "850", "null"]]  # nulls last
    assert "sorted by value desc" in widget.description
    widget.sort = []
    assert widget.view.sort_keys == ()
    assert widget.view.cells(0, 6) == TableView(small_table()).cells(0, 6)


def test_multi_key_sort(anywidget):
    widget = gribtoarrow.table_widget(small_table())
    widget.sort = [["variable", "ascending"], ["level", "descending"]]
    expected = (
        TableView(small_table())
        .sorted("variable")
        .sorted("level", descending=True, append=True)
    )
    assert widget.view.cells(0, 6) == expected.cells(0, 6)
    assert [row[1] for row in widget.view.cells(0, 3)] == ["1000", "500", "300"]


def test_a_bad_sort_goes_to_the_error_and_back(anywidget):
    widget = gribtoarrow.table_widget(small_table(), sort=[("level", "ascending")])
    version = widget.version
    widget.sort = [["nope", "ascending"]]
    assert "unknown column" in widget.error
    assert widget.sort == [["level", "ascending"]] and widget.version == version
    widget.sort = [["level", "up"]]
    assert "sort order" in widget.error and widget.sort == [["level", "ascending"]]
    widget.sort = [["level", "ascending"], ["level", "descending"]]
    assert "once" in widget.error


def test_visible_columns_select_and_reorder(anywidget):
    widget = gribtoarrow.table_widget(small_table(), filter="variable == 't'")
    widget.visible_columns = ["value", "variable"]
    assert (
        widget.columns == ["value", "variable"] and widget.all_columns[0] == "variable"
    )
    assert widget.types[0] == "double"
    assert widget.num_rows == 3  # the filter still applies
    assert widget.view.cells(0, 1) == [["1.5", "t"]]
    assert "2 columns of 3" in widget.description


def test_bad_columns_go_to_the_error_and_back(anywidget):
    widget = gribtoarrow.table_widget(small_table())
    widget.visible_columns = ["level", "nope"]
    assert "unknown column" in widget.error
    assert widget.visible_columns == ["variable", "level", "value"]
    widget.visible_columns = []
    assert "at least one" in widget.error and widget.visible_columns == [
        "variable",
        "level",
        "value",
    ]
    widget.visible_columns = ["level"]
    assert widget.error == "" and widget.columns == ["level"]


# ---- rows -----------------------------------------------------------------------------------------------------------


def test_rows_message(sent):
    widget = gribtoarrow.table_widget(small_table())
    ask(widget, 1, 3, request=42)
    assert sent == [
        {
            "type": "rows",
            "start": 1,
            "cells": [["u", "850", "null"], ["t", "1000", "3.5"]],
            "request": 42,
            "version": widget.version,
        }
    ]


def test_rows_follow_filter_sort_and_version(sent):
    widget = gribtoarrow.table_widget(small_table())
    widget.filter = "variable == 't'"
    widget.sort = [["level", "descending"]]
    ask(widget, 0, 10)
    assert sent[0]["cells"] == [
        ["t", "1000", "3.5"],
        ["t", "500", "1.5"],
        ["t", "300", "0.5"],
    ]
    assert sent[0]["version"] == widget.version == 2


def test_rows_are_clamped_and_capped(sent, monkeypatch):
    widget = gribtoarrow.table_widget(small_table())
    ask(widget, 4, 100)
    assert sent[-1]["start"] == 4 and len(sent[-1]["cells"]) == 2
    ask(widget, 50, 60)
    assert sent[-1]["start"] == 6 and sent[-1]["cells"] == []
    ask(widget, -5, 2)
    assert sent[-1]["start"] == 0 and len(sent[-1]["cells"]) == 2
    ask(widget, 3, 1)
    assert sent[-1]["cells"] == []
    monkeypatch.setattr(_notebook, "_MAX_ROWS", 4)
    ask(widget, 0, 6)
    assert len(sent[-1]["cells"]) == 4


def test_unusable_messages_are_ignored(sent):
    widget = gribtoarrow.table_widget(small_table())
    for content in (
        {"type": "other"},
        {"type": "rows"},
        {"type": "rows", "start": "a", "stop": 1},
        "text",
    ):
        widget._on_message(widget, content, [])
    assert sent == []


def test_an_empty_view(sent):
    widget = gribtoarrow.table_widget(small_table(), filter="level > 99999")
    assert widget.num_rows == 0
    ask(widget, 0, 50)
    assert sent[0]["cells"] == []


def test_long_cells_are_sent_with_a_wide_limit(sent):
    widget = gribtoarrow.table_widget(pa.table({"text": ["x" * 150, "y" * 500]}))
    ask(widget, 0, 2)
    assert sent[0]["cells"][0] == ["x" * 150]
    assert (
        sent[0]["cells"][1][0].endswith("…")
        and len(sent[0]["cells"][1][0]) == _notebook._CELL_WIDTH
    )


def test_large_table_stays_fast_and_converts_only_a_window(sent, monkeypatch):
    import pyarrow.compute as pc

    n = 2_000_000
    values = pa.array(range(n), pa.int64())
    table = pa.table(
        {"id": values, "group": pc.cast(pc.bit_wise_and(values, 7), pa.string())}
    )
    seen = []
    original = _view._to_pylist
    monkeypatch.setattr(
        _view, "_to_pylist", lambda array: (seen.append(len(array)), original(array))[1]
    )
    widget = gribtoarrow.table_widget(table)

    def took(action):
        start = time.perf_counter()
        action()
        return time.perf_counter() - start

    assert took(lambda: setattr(widget, "filter", "id > 1000000 and group == '3'")) < 2
    assert widget.num_rows == 125_000
    assert took(lambda: setattr(widget, "sort", [["id", "descending"]])) < 2
    assert took(lambda: ask(widget, 100_000, 100_000_000)) < 2
    assert sent[-1]["cells"][0] == ["1199995", "3"]
    assert seen and max(seen) <= _notebook._MAX_ROWS


# ---- display --------------------------------------------------------------------------------------------------------


def test_mimebundle_has_the_widget_and_a_static_table(anywidget):
    widget = gribtoarrow.table_widget(small_table())
    widget.filter = "variable == 'v'"
    bundle = widget._repr_mimebundle_()
    assert "application/vnd.jupyter.widget-view+json" in bundle
    assert "<table>" in bundle["text/html"] and "<td>v</td>" in bundle["text/html"]
    assert "<td>u</td>" not in bundle["text/html"]
    assert bundle["text/plain"].startswith("TableView(1 rows of 6")


def test_the_javascript_ships_with_the_package(anywidget):
    source = (Path(_notebook.__file__).with_name("_notebook.js")).read_text("utf-8")
    assert "export default" in source
    assert _notebook._build()._esm == source


# ---- browse(ui=...) -------------------------------------------------------------------------------------------------


def test_browse_ui_notebook_returns_the_widget(anywidget):
    from gribtoarrow._browse import browse

    widget = browse(
        small_table(), ui="notebook", filter="level > 500", columns=["level"]
    )
    assert widget.num_rows == 3 and widget.columns == ["level"]


def test_auto_follows_the_kernel_detection(anywidget, monkeypatch):
    from gribtoarrow import _browse

    monkeypatch.setattr(_notebook, "_in_notebook", lambda: True)
    assert _browse.browse(small_table()).num_rows == 6
    ran = []
    monkeypatch.setattr(_notebook, "_in_notebook", lambda: False)
    monkeypatch.setattr(_browse, "_require_textual", lambda: None)
    monkeypatch.setattr(
        _browse,
        "_build",
        lambda: (
            None,
            lambda view: type("App", (), {"run": lambda self: ran.append(view)})(),
        ),
    )
    assert _browse.browse(small_table()) is None
    assert ran and ran[0].num_rows == 6


def test_ui_is_validated():
    from gribtoarrow._browse import browse

    with pytest.raises(ValueError, match="ui must be"):
        browse(small_table(), ui="web")


def test_reader_browse_passes_ui_through(anywidget):
    reader = GribReader(str(HERE / "norway.grb"))
    widget = reader.browse(ui="notebook", columns=["Values"])
    assert widget.columns == ["Values"]


def test_in_notebook_detection(monkeypatch):
    class Shell:
        config = {}

    class ZMQInteractiveShell(Shell):
        pass

    class Terminal(Shell):
        pass

    class Kernel(Shell):
        config = {"IPKernelApp": {}}

    def fake(shell):
        return type("IPython", (), {"get_ipython": staticmethod(lambda: shell)})

    monkeypatch.delitem(sys.modules, "marimo", raising=False)
    for shell, expected in [
        (ZMQInteractiveShell(), True),
        (Kernel(), True),
        (Terminal(), False),
        (None, False),
    ]:
        monkeypatch.setitem(sys.modules, "IPython", fake(shell))
        assert _notebook._in_notebook() is expected
    monkeypatch.setitem(sys.modules, "IPython", None)
    assert _notebook._in_notebook() is False
    marimo = type("marimo", (), {"running_in_notebook": staticmethod(lambda: True)})
    monkeypatch.setitem(sys.modules, "marimo", marimo)
    assert _notebook._in_notebook() is True


# ---- without anywidget ----------------------------------------------------------------------------------------------


def test_table_widget_without_anywidget_names_the_extra(monkeypatch):
    monkeypatch.setitem(sys.modules, "anywidget", None)
    with pytest.raises(ImportError, match=r"gribtoarrow\[notebook\]"):
        gribtoarrow.table_widget(small_table())
    with pytest.raises(ImportError, match=r"gribtoarrow\[notebook\]"):
        TableView(small_table()).widget()
    with pytest.raises(ImportError, match=r"gribtoarrow\[notebook\]"):
        gribtoarrow.open(str(HERE / "norway.grb")).browse(ui="notebook")


def test_the_package_imports_without_the_notebook_packages():
    code = (
        "import sys\n"
        "for name in ('anywidget', 'IPython', 'marimo', 'textual', 'ipywidgets'):\n"
        "    sys.modules[name] = None\n"
        "import gribtoarrow\n"
        "assert callable(gribtoarrow.table_widget)\n"
        "assert gribtoarrow._notebook._in_notebook() is False\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, cwd=HERE
    )
    assert result.returncode == 0, result.stderr


# ---- the grid's JavaScript ------------------------------------------------------------------------------------------


def test_the_javascript_helpers_pass_their_node_tests():
    node = shutil.which("node")
    tests = sorted((HERE / "js").glob("*.test.mjs"))
    if node is None or not tests:
        pytest.skip("node is not installed (or tests/js is not shipped)")
    result = subprocess.run(
        [node, "--test", *map(str, tests)], capture_output=True, text=True, timeout=120
    )
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-2000:]
