"""The terminal browser: driven headlessly with Textual's Pilot, plus the behaviour without Textual."""

import asyncio
import sys

import pyarrow as pa
import pytest

import gribtoarrow
from gribtoarrow import TableView, cli


def small_table():
    return pa.table(
        {
            "variable": pa.array(["t", "u", "t", "v", "u", "t"]).dictionary_encode(),
            "level": pa.array([500, 850, 1000, 850, 200, 300], pa.int64()),
            "value": pa.array([1.5, None, 3.5, 4.0, 5.0, 0.5]),
        }
    )


def run(table, scenario, size=(100, 30)):
    """Run `scenario(app, pilot)` against a headless browser on the table and return the app."""
    from gribtoarrow._browse import BrowserApp

    async def go():
        app = BrowserApp(TableView(table))
        async with app.run_test(size=size) as pilot:
            await pilot.pause()
            await scenario(app, pilot)
        return app

    return asyncio.run(go())


async def settle(app, pilot):
    """Wait for the worker thread behind a filter or sort, then for the screen to catch up."""
    await app.workers.wait_for_complete()
    await pilot.pause()


async def type_filter(app, pilot, text):
    await pilot.press("slash")
    app.query_one("#filter").value = text
    await pilot.press("enter")
    await settle(app, pilot)


def test_filter_with_the_keyboard():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        assert app.view.num_rows == 6
        assert app.status_text.startswith("6 of 6 rows")
        await pilot.press("slash")
        assert app.focused is app.query_one("#filter")
        for char in "level":
            await pilot.press(char)
        await pilot.press("space", "greater_than_sign", "space", "5", "0", "0")
        assert app.query_one("#filter").value == "level > 500"
        await pilot.press("enter")
        await settle(app, pilot)
        assert app.view.num_rows == 3
        assert app.view.filter_text == "level > 500"
        assert app.status_text.startswith("3 of 6 rows")
        assert app.focused is app.grid

    run(small_table(), scenario)


def test_escape_clears_the_filter():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        await type_filter(app, pilot, "level > 500")
        assert app.view.num_rows == 3
        await pilot.press("escape")
        await settle(app, pilot)
        assert app.view.num_rows == 6
        assert app.query_one("#filter").value == ""

    run(small_table(), scenario)


def test_sort_keys():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        await pilot.press("right")  # the level column
        await pilot.press("s")
        await settle(app, pilot)
        assert app.view.sort_keys == (("level", "ascending"),)
        assert app.view.window(0, 1)["level"].to_pylist() == [200]
        await pilot.press("S")
        await settle(app, pilot)
        assert app.view.sort_keys == (("level", "descending"),)
        assert app.view.window(0, 1)["level"].to_pylist() == [1000]
        assert "level" in app.status_text

    run(small_table(), scenario)


def test_clicking_a_header_sorts():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        from gribtoarrow._browse import ArrowGrid

        await pilot.click(ArrowGrid, offset=(15, 0))
        await settle(app, pilot)
        assert len(app.view.sort_keys) == 1
        name, order = app.view.sort_keys[0]
        assert order == "ascending"
        await pilot.click(ArrowGrid, offset=(15, 0))
        await settle(app, pilot)
        assert app.view.sort_keys == ((name, "descending"),)

    run(small_table(), scenario)


def test_a_bad_filter_keeps_the_rows_and_shows_the_error():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        await type_filter(app, pilot, "level > 500")
        before = app.view
        await type_filter(app, pilot, "levl >")
        assert app.view is before
        assert app.view.num_rows == 3
        assert app.status_text.startswith("filter error:")
        assert app.status_is_error
        await type_filter(app, pilot, "levl > 5")
        assert "did you mean 'level'" in app.status_text

    run(small_table(), scenario)


def test_q_quits():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        await pilot.press("q")
        await pilot.pause()

    app = run(small_table(), scenario)
    assert app.return_code in (0, None)


def test_cursor_keys_move_and_scroll():
    pytest.importorskip("textual")
    table = pa.table({"n": list(range(200)), "m": list(range(200))})

    async def scenario(app, pilot):
        grid = app.grid
        await pilot.press("down", "down", "right")
        assert (grid.cursor_row, grid.cursor_col) == (2, 1)
        await pilot.press("pagedown")
        assert grid.cursor_row == 2 + grid._page
        await pilot.press("end")
        assert grid.cursor_row == 199
        assert grid.scroll_offset.y > 0
        await pilot.press("home")
        assert grid.cursor_row == 0 and grid.scroll_offset.y == 0
        await pilot.press("pageup", "left", "left")
        assert (grid.cursor_row, grid.cursor_col) == (0, 0)

    run(table, scenario)


def test_empty_tables_render():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        assert app.status_text.startswith("0 of 0 rows")
        await pilot.press("down", "right", "s", "S", "pagedown", "end")
        await settle(app, pilot)
        await type_filter(app, pilot, "a > 1")
        assert app.view.num_rows == 0

    run(
        pa.table({"a": pa.array([], pa.int64()), "b": pa.array([], pa.string())}),
        scenario,
    )
    run(pa.table({}), lambda app, pilot: pilot.pause())


def test_a_filter_with_no_match_renders():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        await type_filter(app, pilot, "level > 99999")
        assert app.view.num_rows == 0
        assert app.status_text.startswith("0 of 6 rows")

    run(small_table(), scenario)


def test_the_cached_window_stays_near_the_viewport():
    pytest.importorskip("textual")
    n = 1_000_000
    table = pa.table({"x": pa.array(range(n)), "y": pa.array(range(n))})

    async def scenario(app, pilot):
        grid = app.grid
        height = grid.size.height
        assert 0 < grid.cache_size <= 4 * height
        await pilot.press("end")
        await pilot.pause()
        assert grid.cursor_row == n - 1
        assert 0 < grid.cache_size <= 4 * height
        await pilot.press("pageup")
        await pilot.pause()
        assert 0 < grid.cache_size <= 4 * height

    run(table, scenario)


def test_initial_filter_and_sort_are_shown():
    pytest.importorskip("textual")
    from gribtoarrow._browse import BrowserApp

    async def go():
        view = TableView(
            small_table(), filter="level > 300", sort=[("level", "descending")]
        )
        app = BrowserApp(view)
        async with app.run_test(size=(100, 30)) as pilot:
            await pilot.pause()
            assert app.query_one("#filter").value == "level > 300"
            assert app.status_text.startswith("4 of 6 rows")

    asyncio.run(go())


# ---- the column picker ----------------------------------------------------------------------------------------------


def picker(app):
    from gribtoarrow._browse import ColumnPicker

    assert isinstance(app.screen, ColumnPicker)
    return app.screen


def test_picker_toggles_and_applies():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        await pilot.press("c")
        await pilot.pause()
        screen = picker(app)
        assert screen.selection_list.selected == ["variable", "level", "value"]
        await pilot.press("down", "space")  # the list, and the first column, "variable"
        await pilot.press("enter")
        await pilot.pause()
        assert app.view.columns == ["level", "value"]
        assert app.view.num_rows == 6
        assert app.status_text.startswith("6 of 6 rows  2 of 3 columns")
        assert app.focused is app.grid

    run(small_table(), scenario)


def test_picker_narrows_by_typing():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        await pilot.press("c")
        await pilot.pause()
        screen = picker(app)
        await pilot.press("ctrl+n")  # none
        await pilot.press("l", "e", "v")  # the search box has the focus already
        await pilot.pause()
        assert screen.shown == ["level"]
        await pilot.press("down")  # still the search box: move on to the list
        screen.selection_list.focus()
        await pilot.press("space")
        await pilot.press("enter")
        await pilot.pause()
        assert app.view.columns == ["level"]

    run(small_table(), scenario)


def test_picker_keeps_ticks_across_narrowing():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        await pilot.press("c")
        await pilot.pause()
        await pilot.press("ctrl+n")
        screen = picker(app)
        await pilot.press("down", "space")  # the list, and ticks "variable"
        await pilot.press("slash", "v", "a", "l", "u")
        await pilot.pause()
        assert screen.shown == ["value"]
        screen.selection_list.focus()
        await pilot.press("space")
        await pilot.press("enter")
        await pilot.pause()
        assert app.view.columns == ["variable", "value"]

    run(small_table(), scenario)


def test_picker_letters_do_not_trigger_browser_keys():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        await pilot.press("c")
        await pilot.pause()
        await pilot.press("s", "q", "H")
        await pilot.pause()
        screen = picker(app)  # still open, and nothing was sorted or hidden
        assert screen.query_one("#picker-search").value == "sqH"
        assert app.view.sort_keys == () and app.view.columns == [
            "variable",
            "level",
            "value",
        ]

    run(small_table(), scenario)


def test_picker_all_after_none():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        await pilot.press("c")
        await pilot.pause()
        await pilot.press("ctrl+n", "ctrl+a", "enter")
        await pilot.pause()
        assert app.view.columns == ["variable", "level", "value"]


def test_picker_search_starting_with_a_or_n_narrows_the_fresh_picker():
    pytest.importorskip("textual")
    table = pa.table({"alpha": [1], "beta": [2], "name": [3], "nope": [4], "zeta": [5]})

    async def scenario(app, pilot):
        await pilot.press("c")
        await pilot.pause()
        screen = picker(app)
        assert app.focused is screen.query_one("#picker-search")
        await pilot.press("a", "l")
        await pilot.pause()
        assert screen.shown == ["alpha"]
        screen.query_one("#picker-search").value = ""
        await pilot.pause()
        await pilot.press("n", "a")
        await pilot.pause()
        assert screen.shown == ["name"]
        assert screen.query_one("#picker-search").value == "na"
        await pilot.press("escape")

    run(table, scenario)


def test_picker_all_and_none_keys_act_on_the_listed_columns():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        await pilot.press("c")
        await pilot.pause()
        screen = picker(app)
        await pilot.press("ctrl+n")  # from the search box
        assert screen.selection_list.selected == []
        await pilot.press("l", "e", "v", "ctrl+a")  # only the listed "level"
        await pilot.pause()
        assert screen.selection_list.selected == ["level"]
        await pilot.press("down")  # to the list
        assert app.focused is screen.selection_list
        await pilot.press("ctrl+n", "ctrl+a")  # and from the list
        assert screen.selection_list.selected == ["level"]
        await pilot.press("space", "enter")  # unticks it, applies: nothing left
        await pilot.pause()
        assert "at least one column" in screen.message
        await pilot.press("space", "enter")
        await pilot.pause()
        assert app.view.columns == ["level"]

    run(small_table(), scenario)


def test_picker_enter_applies_from_the_search_box():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        await pilot.press("c")
        await pilot.pause()
        await pilot.press("ctrl+n", "v", "a", "l", "u", "ctrl+a", "enter")
        await pilot.pause()
        assert app.view.columns == ["value"]

    run(small_table(), scenario)

    run(small_table(), scenario)


def test_picker_refuses_an_empty_selection():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        await pilot.press("c")
        await pilot.pause()
        await pilot.press("ctrl+n", "enter")
        await pilot.pause()
        screen = picker(app)  # still open
        assert "at least one column" in screen.message
        await pilot.press("down", "space", "enter")  # tick one, apply
        await pilot.pause()
        assert app.view.columns == ["variable"]

    run(small_table(), scenario)


def test_picker_escape_cancels():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        await pilot.press("c")
        await pilot.pause()
        await pilot.press("ctrl+n", "escape")
        await pilot.pause()
        assert app.screen is app.screen_stack[0]
        assert app.view.columns == ["variable", "level", "value"]

    run(small_table(), scenario)


def test_hide_the_cursor_column():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        await pilot.press("right", "H")
        assert app.view.columns == ["variable", "value"]
        assert app.grid.cursor_column_name == "value"
        await pilot.press("H")  # the last column: the cursor moves back
        assert app.view.columns == ["variable"]
        assert app.grid.cursor_col == 0
        await pilot.press("H")  # never the last one
        assert app.view.columns == ["variable"]
        assert "cannot hide" in app.status_text

    run(small_table(), scenario)


def test_move_columns():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        await pilot.press("right_square_bracket")
        assert app.view.columns == ["level", "variable", "value"]
        assert app.grid.cursor_column_name == "variable"
        await pilot.press("right_square_bracket", "right_square_bracket")  # the end
        assert app.view.columns == ["level", "value", "variable"]
        await pilot.press("left_square_bracket")
        assert app.view.columns == ["level", "variable", "value"]
        await pilot.press("left_square_bracket", "left_square_bracket")  # the start
        assert app.view.columns == ["variable", "level", "value"]
        assert app.grid.cursor_col == 0

    run(small_table(), scenario)


def test_the_sort_survives_hiding_its_column():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        await pilot.press("right", "s")
        await settle(app, pilot)
        assert app.view.window(0, 1)["level"].to_pylist() == [200]
        await pilot.press("H")
        assert app.view.columns == ["variable", "value"]
        assert app.view.sort_keys == (("level", "ascending"),)
        assert "sorted by level (hidden) ascending" in app.status_text
        assert "2 of 3 columns" in app.status_text
        # sorting and the header click go on working with the projected columns
        await pilot.press("S")
        await settle(app, pilot)
        assert app.view.sort_keys == (("value", "descending"),)
        assert app.view.columns == ["variable", "value"]
        assert app.view.window(0, 1)["value"].to_pylist() == [5.0]

    run(small_table(), scenario)


def test_header_click_after_moving_columns():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        from gribtoarrow._browse import ArrowGrid

        await pilot.press("right_square_bracket")  # variable moves to second place
        await pilot.click(ArrowGrid, offset=(1, 0))  # the first column is now "level"
        await settle(app, pilot)
        assert app.view.sort_keys == (("level", "ascending"),)
        assert app.view.columns == ["level", "variable", "value"]

    run(small_table(), scenario)


def test_filter_on_a_hidden_column():
    pytest.importorskip("textual")

    async def scenario(app, pilot):
        await pilot.press("right", "H")
        await type_filter(app, pilot, "level > 500")
        assert app.view.num_rows == 3
        assert app.view.columns == ["variable", "value"]

    run(small_table(), scenario)


def test_browse_passes_columns_and_filter_through(monkeypatch):
    pytest.importorskip("textual")
    from gribtoarrow import _browse

    seen = []

    class FakeApp:
        def __init__(self, view):
            seen.append(view)

        def run(self):
            pass

    monkeypatch.setattr(_browse, "_build", lambda: (None, FakeApp))

    class Reader:
        def to_table(self, **kwargs):
            assert kwargs == {"h3_resolution": 3}  # no columns, no filter
            return small_table()

    _browse.browse(Reader(), columns=["level"], filter="level > 300", h3_resolution=3)
    assert seen[0].columns == ["level"]
    assert seen[0].filter_text == "level > 300"
    with pytest.raises(ValueError, match="unknown column"):
        _browse.browse(small_table(), columns=["nope"])
    with pytest.raises(TypeError):
        _browse.browse(small_table(), h3_resolution=3)


def test_columns_option_of_the_command_line():
    parsed = cli._split_columns("level, variable ,value")
    assert parsed == ["level", "variable", "value"]
    with pytest.raises(ValueError):
        cli._split_columns("a,,b")


def test_view_with_unknown_columns_is_a_usage_error(resource, capsys):
    pytest.importorskip("textual")
    status = cli.main(["view", str(resource / "norway.grb"), "--columns", "variabl"])
    assert status == cli.EXIT_USAGE
    err = capsys.readouterr().err
    assert "--columns" in err and "unknown column 'variabl'" in err
    assert "variable" in err  # the closest match
    status = cli.main(["view", str(resource / "norway.grb"), "--columns", "a,,b"])
    assert status == cli.EXIT_USAGE


def test_view_columns_hint_at_values(resource, capsys):
    status = cli.main(["view", str(resource / "norway.grb"), "--columns", "shortName"])
    assert status == cli.EXIT_USAGE
    assert (
        "unknown column 'shortName' (available with --values)"
        in capsys.readouterr().err
    )
    status = cli.main(["view", str(resource / "norway.grb"), "--columns", "nonsense"])
    assert status == cli.EXIT_USAGE
    assert "available with --values" not in capsys.readouterr().err
    status = cli.main(
        ["view", str(resource / "norway.grb"), "--values", "--columns", "start_step"]
    )
    assert status == cli.EXIT_USAGE
    assert "available with --values" not in capsys.readouterr().err


def test_view_help_describes_the_columns(capsys):
    with pytest.raises(SystemExit):
        cli.main(["view", "--help"])
    text = " ".join(capsys.readouterr().out.split())
    assert "one row per message" in text and "start_step" in text and "--values" in text


def test_view_opens_with_the_chosen_columns(resource, monkeypatch):
    pytest.importorskip("textual")
    from gribtoarrow import _browse

    seen = []
    monkeypatch.setattr(_browse, "browse", lambda view, **kw: seen.append(view))
    status = cli.main(
        [
            "view",
            str(resource / "norway.grb"),
            "--values",
            "--columns",
            "Values,Latitudes",
        ]
    )
    assert status == cli.EXIT_OK
    assert seen[0].columns == ["Values", "Latitudes"]


# ---- without Textual ------------------------------------------------------------------------------------------------


@pytest.fixture()
def no_textual(monkeypatch):
    monkeypatch.setitem(sys.modules, "textual", None)


def test_the_module_imports_without_textual(no_textual):
    import importlib

    import gribtoarrow._browse as browse_module

    importlib.reload(browse_module)
    assert callable(browse_module.browse)


def test_browse_without_textual_names_the_extra(no_textual, resource):
    with pytest.raises(ImportError, match=r"gribtoarrow\[tui\]"):
        gribtoarrow.open(resource / "norway.grb").browse()
    with pytest.raises(ImportError, match=r"gribtoarrow\[tui\]"):
        from gribtoarrow._browse import browse

        browse(small_table())


def test_view_without_textual_reports_missing_extra(no_textual, resource, capsys):
    status = cli.main(["--error-format", "json", "view", str(resource / "norway.grb")])
    assert status == cli.EXIT_ERROR
    assert "missing_extra" in capsys.readouterr().err


def test_view_checks_columns_before_textual(no_textual, resource, capsys):
    status = cli.main(["view", str(resource / "norway.grb"), "--columns", "shortName"])
    assert status == cli.EXIT_USAGE
    assert "available with --values" in capsys.readouterr().err
    status = cli.main(["view", str(tmp_missing(resource)), "--columns", "nonsense"])
    assert status == cli.EXIT_INPUT  # the input comes first


def tmp_missing(resource):
    return resource / "no_such_file.grib"


def test_view_of_a_missing_file_is_an_input_error(tmp_path, capsys):
    status = cli.main(["view", str(tmp_path / "nothing.grib")])
    assert status == cli.EXIT_INPUT
    assert "no such file" in capsys.readouterr().err


def test_view_with_a_bad_filter_is_a_usage_error(resource, capsys):
    pytest.importorskip("textual")
    status = cli.main(
        ["view", str(resource / "norway.grb"), "--filter", "nonsense_column > 1"]
    )
    assert status == cli.EXIT_USAGE
    assert "unknown column" in capsys.readouterr().err
