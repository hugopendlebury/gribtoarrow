"""A terminal browser for tables: scroll, filter and sort millions of rows.

Needs Textual (``pip install 'gribtoarrow[tui]'``), imported only when a browser is built, so importing this module
(or the package) works without it. The grid draws through Textual's line API from a `TableView`: only the rows in and
around the viewport are ever turned into text, and filtering and sorting run in a worker thread.
"""

from __future__ import annotations

import functools
from collections.abc import Sequence
from typing import Any

from . import _notebook
from ._filter import FilterError
from ._view import TableView, make_view

__all__ = ["browse"]

_INSTALL_HINT = "pip install 'gribtoarrow[tui]'"
_UIS = ("auto", "terminal", "notebook")
#: widest a column is drawn, in characters
_MAX_CELL = 40
#: rows measured to choose the column widths
_WIDTH_SAMPLE = 200


def _require_textual() -> None:
    try:
        import textual  # noqa: F401
    except ImportError as error:
        raise ImportError(
            f"the terminal browser needs Textual: {_INSTALL_HINT}"
        ) from error


def browse(
    data: Any,
    *,
    columns: Sequence[str] | None = None,
    filter: str | None = None,
    ui: str = "auto",
    **to_table_kwargs: Any,
) -> Any:
    """
    Open an interactive browser on a table, a `TableView` or a gribtoarrow reader.

    A reader is decoded with ``to_table(**to_table_kwargs)`` first. ``columns`` are the columns to show at the start
    (in this order) and ``filter`` the filter to start with; neither is passed on to ``to_table``. ``ui`` is
    ``"terminal"`` (the Textual browser; returns None when it closes), ``"notebook"`` (returns the notebook widget,
    see `table_widget`: put it last in a cell to show it) or ``"auto"``, the notebook inside a Jupyter kernel or
    marimo and the terminal elsewhere. Terminal keys: ``/`` filter, ``s`` / ``S`` sort the column under the cursor,
    ``c`` choose the columns, ``H`` hide the cursor column, ``[`` / ``]`` move it, ``q`` quit. Raises ImportError when
    the needed extra (``tui`` or ``notebook``) is not installed, ValueError for an unknown column or ``ui`` and
    FilterError for a filter that cannot be compiled.
    """
    if ui not in _UIS:
        raise ValueError(f"ui must be one of {', '.join(map(repr, _UIS))}, not {ui!r}")
    if ui == "auto":
        ui = "notebook" if _notebook._in_notebook() else "terminal"
    if ui == "notebook":
        return _notebook.table_widget(
            data, columns=columns, filter=filter, **to_table_kwargs
        )
    _require_textual()
    view = make_view(
        data, columns=columns, filter=filter, to_table_kwargs=to_table_kwargs
    )
    _build()[1](view).run()
    return None


@functools.lru_cache(maxsize=1)
def _build() -> tuple[type, type, type]:
    """Define the Textual classes (once, and only when Textual is there)."""
    _require_textual()
    import pyarrow as pa
    from rich.segment import Segment
    from rich.style import Style
    from textual import events, on, work
    from textual.app import App, ComposeResult
    from textual.binding import Binding
    from textual.containers import Vertical
    from textual.geometry import Size
    from textual.message import Message
    from textual.screen import ModalScreen
    from textual.scroll_view import ScrollView
    from textual.strip import Strip
    from textual.widgets import Footer, Input, SelectionList, Static
    from textual.widgets.selection_list import Selection

    header_style = Style(bold=True, color="white", bgcolor="dark_blue")
    row_style = Style()
    cursor_row_style = Style(bgcolor="grey23")
    cursor_cell_style = Style(bold=True, color="black", bgcolor="cyan")
    gap = "  "

    class ArrowGrid(ScrollView, can_focus=True):
        """The rows of a `TableView`, drawn line by line from a cached window around the viewport."""

        BINDINGS = [
            Binding("up", "move(-1, 0)", "Up", show=False),
            Binding("down", "move(1, 0)", "Down", show=False),
            Binding("left", "move(0, -1)", "Left", show=False),
            Binding("right", "move(0, 1)", "Right", show=False),
            Binding("pageup", "page(-1)", "Page up", show=False),
            Binding("pagedown", "page(1)", "Page down", show=False),
            Binding("home", "jump(0)", "First row", show=False),
            Binding("end", "jump(-1)", "Last row", show=False),
        ]

        class HeaderClicked(Message):
            def __init__(self, column: str) -> None:
                super().__init__()
                self.column = column

        def __init__(self, view: TableView, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.view = view
            self.cursor_row = 0
            self.cursor_col = 0
            self._cache_start = 0
            self._cache: list[list[str]] = []
            self._widths: list[int] = []
            self._set_widths(view)

        def on_mount(self) -> None:
            self._resize()

        # model --------------------------------------------------------------------------------------------------

        @property
        def cache_size(self) -> int:
            """How many rows are currently held as text."""
            return len(self._cache)

        @property
        def cursor_column_name(self) -> str:
            return self.view.schema.names[self.cursor_col]

        def _set_widths(self, view: TableView) -> None:
            names = view.schema.names
            sample = TableView(view.source.select(view.columns)).cells(
                0, _WIDTH_SAMPLE, _MAX_CELL
            )
            self._widths = [
                min(
                    _MAX_CELL + 2,
                    max([len(name) + 2, *(len(row[i]) for row in sample)]),
                )
                for i, name in enumerate(names)
            ]
            self._right = [
                pa.types.is_integer(t)
                or pa.types.is_floating(t)
                or pa.types.is_decimal(t)
                for t in (view.schema.field(n).type for n in names)
            ]

        def _resize(self) -> None:
            width = sum(self._widths) + len(gap) * max(len(self._widths) - 1, 0)
            self.virtual_size = Size(
                width, self.view.num_rows + 1
            )  # one spare line so the last row can scroll up

        def set_view(self, view: TableView) -> None:
            """Show another view of the same table: back to the top, same column."""
            same_schema = view.schema.equals(self.view.schema)
            self.view = view
            if not same_schema:
                self.cursor_col = 0
                self._set_widths(view)
            self.cursor_row = 0
            self._cache, self._cache_start = [], 0
            self._resize()
            self.scroll_to(0, 0, animate=False)
            self.refresh()

        def set_columns(self, view: TableView, column: str | None = None) -> None:
            """Show the same rows with other columns: the cursor row stays; the cursor goes to ``column`` if given."""
            self.view = view
            self._set_widths(view)
            self._cache, self._cache_start = [], 0
            names = view.schema.names
            if column is not None and column in names:
                self.cursor_col = names.index(column)
            self.cursor_col = max(0, min(self.cursor_col, len(names) - 1))
            self._resize()
            self._reveal_cursor()

        @property
        def _page(self) -> int:
            return max(self.size.height - 1, 1)

        def _ensure_cache(self, first: int, last: int) -> None:
            """Make the cache cover rows [first, last): the viewport plus a page either side."""
            end = self._cache_start + len(self._cache)
            if self._cache and first >= self._cache_start and last <= end:
                return
            page = self._page
            self._cache_start = max(first - page, 0)
            self._cache = self.view.cells(self._cache_start, last + page, _MAX_CELL)

        # drawing ------------------------------------------------------------------------------------------------

        def _fit(self, text: str, column: int, header: bool = False) -> str:
            width = self._widths[column]
            if header:
                names = self.view.schema.names
                marker = ""
                for position, (name, order) in enumerate(self.view.sort_keys):
                    if name == names[column]:
                        marker = ("▲" if order == "ascending" else "▼") + (
                            str(position + 1) if len(self.view.sort_keys) > 1 else ""
                        )
                text = f"{text} {marker}" if marker else text
            if len(text) > width:
                text = text[: width - 1] + "…"
            return text.rjust(width) if self._right[column] else text.ljust(width)

        def _line(
            self,
            texts: list[str],
            base: Style,
            cell: Style | None,
            header: bool = False,
        ) -> Strip:
            segments: list[Segment] = []
            for column, text in enumerate(texts):
                if column:
                    segments.append(Segment(gap, base))
                style = (
                    cell if (cell is not None and column == self.cursor_col) else base
                )
                segments.append(Segment(self._fit(text, column, header), style))
            return Strip(segments)

        def render_line(self, y: int) -> Strip:
            width = self.size.width
            scroll_x, scroll_y = self.scroll_offset
            if y == 0:
                strip = self._line(
                    list(self.view.schema.names), header_style, None, header=True
                )
            else:
                row = scroll_y + y - 1
                if row >= self.view.num_rows:
                    return Strip.blank(width)
                self._ensure_cache(scroll_y, scroll_y + self.size.height)
                index = row - self._cache_start
                if not 0 <= index < len(self._cache):
                    return Strip.blank(width)
                is_cursor = row == self.cursor_row
                strip = self._line(
                    self._cache[index],
                    cursor_row_style if is_cursor else row_style,
                    cursor_cell_style if is_cursor else None,
                )
            return strip.crop(scroll_x, scroll_x + width).adjust_cell_length(
                width, header_style if y == 0 else row_style
            )

        # cursor -------------------------------------------------------------------------------------------------

        def _column_span(self, column: int) -> tuple[int, int]:
            start = sum(self._widths[:column]) + len(gap) * column
            return start, start + self._widths[column]

        def _column_at(self, x: int) -> int | None:
            for column in range(len(self._widths)):
                start, end = self._column_span(column)
                if start <= x < end + len(gap):
                    return column
            return None

        def _reveal_cursor(self) -> None:
            _, scroll_y = self.scroll_offset
            if self.cursor_row < scroll_y:
                self.scroll_to(y=self.cursor_row, animate=False)
            elif self.cursor_row >= scroll_y + self._page:
                self.scroll_to(y=self.cursor_row - self._page + 1, animate=False)
            if self._widths:
                start, end = self._column_span(self.cursor_col)
                scroll_x = self.scroll_offset.x
                if start < scroll_x:
                    self.scroll_to(x=start, animate=False)
                elif end > scroll_x + self.size.width:
                    self.scroll_to(x=max(end - self.size.width, 0), animate=False)
            self.refresh()

        def action_move(self, rows: int, columns: int) -> None:
            self.move_cursor(self.cursor_row + rows, self.cursor_col + columns)

        def action_page(self, direction: int) -> None:
            self.move_cursor(self.cursor_row + direction * self._page, self.cursor_col)

        def action_jump(self, row: int) -> None:
            self.move_cursor(0 if row == 0 else self.view.num_rows - 1, self.cursor_col)

        def move_cursor(self, row: int, column: int) -> None:
            self.cursor_row = max(0, min(row, self.view.num_rows - 1))
            self.cursor_col = max(0, min(column, len(self._widths) - 1))
            self._reveal_cursor()

        def on_click(self, event: events.Click) -> None:
            if not self._widths:
                return
            column = self._column_at(event.x + self.scroll_offset.x)
            if column is None:
                return
            if event.y == 0:
                self.cursor_col = column
                self.post_message(self.HeaderClicked(self.view.schema.names[column]))
            else:
                row = self.scroll_offset.y + event.y - 1
                if row < self.view.num_rows:
                    self.move_cursor(row, column)

    class ColumnPicker(ModalScreen):
        """Choose the visible columns: a checklist of every column, narrowed by typing.

        The search box has the focus when the picker opens, so every letter narrows the list. Down or Tab moves to the
        list, where Space toggles a column. Ctrl+A checks and Ctrl+N unchecks the listed columns (from either widget),
        Enter applies (from either), Esc cancels. Dismisses with the chosen names (display order) or None.
        """

        CSS = """
        ColumnPicker { align: center middle; }
        #picker { width: 60; height: 80%; max-height: 40; border: round $accent; background: $surface; padding: 0 1; }
        #picker-list { height: 1fr; }
        #picker-help { color: $text-muted; }
        #picker-message { color: $error; }
        """
        BINDINGS = [
            Binding("escape", "cancel", "Cancel"),
            Binding("enter", "apply", "Apply", priority=True),
            Binding("ctrl+a", "check_all", "All", priority=True),
            Binding("ctrl+n", "check_none", "None", priority=True),
            Binding("slash", "search", "Search"),
        ]

        def __init__(self, names: Sequence[str], visible: Sequence[str]) -> None:
            super().__init__()
            self.names = list(names)
            self.order = list(visible)  # display order of the columns shown now
            self.checked = set(visible)
            self.shown: list[str] = []
            self.message = ""

        def compose(self) -> ComposeResult:
            with Vertical(id="picker"):
                yield Static("Columns", id="picker-title")
                yield Input(
                    placeholder="type to narrow the list",
                    id="picker-search",
                    select_on_focus=False,
                )
                yield SelectionList[str](id="picker-list")
                yield Static(
                    "type to search, down/tab: list, space toggle, ctrl+a all, ctrl+n none, enter apply, esc cancel",
                    id="picker-help",
                )
                yield Static("", id="picker-message")

        @property
        def selection_list(self) -> Any:
            return self.query_one("#picker-list", SelectionList)

        def on_mount(self) -> None:
            self._fill()
            self.query_one("#picker-search", Input).focus()

        def _sync(self) -> None:
            """Take the ticks of the listed columns into `checked`."""
            listed = set(self.shown)
            self.checked = (self.checked - listed) | set(self.selection_list.selected)

        def _fill(self) -> None:
            text = self.query_one("#picker-search", Input).value.strip().lower()
            self.shown = [n for n in self.names if text in n.lower()]
            options = self.selection_list
            options.clear_options()
            options.add_options(
                [Selection(n, n, n in self.checked) for n in self.shown]
            )
            if self.shown:
                options.highlighted = 0

        def result(self) -> list[str]:
            """The checked columns: those already shown keep their order, new ones follow in table order."""
            self._sync()
            kept = [n for n in self.order if n in self.checked]
            return kept + [n for n in self.names if n in self.checked and n not in kept]

        @on(Input.Changed, "#picker-search")
        def _narrow(self, event: Input.Changed) -> None:
            self._sync()
            self._fill()

        @on(Input.Submitted, "#picker-search")
        def _search_submitted(self, event: Input.Submitted) -> None:
            self.action_apply()

        def on_key(self, event: events.Key) -> None:
            """Down in the search box moves to the list; a letter typed in the list goes on to the search."""
            if self.focused is self.query_one("#picker-search", Input):
                if event.key == "down":
                    self.selection_list.focus()
                    event.stop()
                return
            if (
                self.focused is self.selection_list
                and event.is_printable
                and event.character not in (None, " ", "/")
            ):
                box = self.query_one("#picker-search", Input)
                box.focus()
                box.value += event.character or ""
                box.action_end()
                event.stop()

        def action_search(self) -> None:
            self.query_one("#picker-search", Input).focus()

        def action_check_all(self) -> None:
            self.selection_list.select_all()

        def action_check_none(self) -> None:
            self.selection_list.deselect_all()

        def action_apply(self) -> None:
            chosen = self.result()
            if not chosen:
                self.message = "select at least one column"
                self.query_one("#picker-message", Static).update(self.message)
                return
            self.dismiss(chosen)

        def action_cancel(self) -> None:
            self.dismiss(None)

    class BrowserApp(App):
        """Browse a `TableView`: filter box on top, the grid, a status line and the key help."""

        CSS = """
        #filter { dock: top; }
        ArrowGrid { height: 1fr; }
        #status { height: 1; padding: 0 1; background: $panel; }
        #status.error { background: $error; color: $text; }
        """
        BINDINGS = [
            Binding("slash", "focus_filter", "Filter"),
            Binding("escape", "clear_filter", "Clear filter"),
            Binding("s", "sort(False)", "Sort asc"),
            Binding("S", "sort(True)", "Sort desc"),
            Binding("c", "pick_columns", "Columns"),
            Binding("H", "hide_column", "Hide column"),
            Binding("left_square_bracket", "move_column(-1)", "Column left"),
            Binding("right_square_bracket", "move_column(1)", "Column right"),
            Binding("q", "quit", "Quit"),
        ]

        def __init__(self, view: TableView, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.view = view
            self.status_text = ""
            self.status_is_error = False
            self.notice = ""

        def compose(self) -> ComposeResult:
            yield Input(
                value=self.view.filter_text or "",
                placeholder="/ to filter: level > 500 and variable in ('t', 'u'), or free text",
                id="filter",
            )
            yield ArrowGrid(self.view, id="grid")
            yield Static("", id="status")
            yield Footer()

        @property
        def grid(self) -> ArrowGrid:
            return self.query_one(ArrowGrid)

        def on_mount(self) -> None:
            self.title = "gribtoarrow"
            self.grid.focus()
            self._show_status()

        # status -------------------------------------------------------------------------------------------------

        def _show_status(self, error: str | None = None) -> None:
            view = self.view
            if error is not None:
                text = f"filter error: {error}"
            else:
                text = f"{view.num_rows:,} of {view.total_rows:,} rows"
                if len(view.columns) < len(view.all_columns):
                    text += f"  {len(view.columns)} of {len(view.all_columns)} columns"
                if view.sort_keys:
                    shown = set(view.columns)
                    text += "  sorted by " + ", ".join(
                        f"{n}{'' if n in shown else ' (hidden)'} {o}"
                        for n, o in view.sort_keys
                    )
                if self.notice:
                    text += f"  [{self.notice}]"
                    self.notice = ""

            self.status_text, self.status_is_error = text, error is not None
            status = self.query_one("#status", Static)
            status.update(text)
            status.set_class(error is not None, "error")

        # filter and sort (in a worker thread) -------------------------------------------------------------------

        @work(thread=True, exclusive=True, group="query")
        def _query(self, change: Any) -> None:
            try:
                view = change(self.view)
            except (FilterError, ValueError) as error:
                self.call_from_thread(self._show_status, str(error))
            else:
                self.call_from_thread(self._apply, view)

        def _apply(self, view: TableView) -> None:
            if (
                self.view.columns and view.columns != self.view.columns
            ):  # the columns changed while the worker ran
                view = view.select_columns(self.view.columns)
            self.view = view
            self.grid.set_view(view)
            self._show_status()

        def action_focus_filter(self) -> None:
            self.query_one("#filter", Input).focus()

        def action_clear_filter(self) -> None:
            box = self.query_one("#filter", Input)
            box.value = ""
            self.grid.focus()
            if self.view.filter_text is not None:
                self._query(lambda view: view.filtered(None))
            else:
                self._show_status()

        def action_sort(self, descending: bool) -> None:
            if not self.view.schema.names:
                return
            column = self.grid.cursor_column_name
            self._query(lambda view: view.sorted(column, descending))

        # columns (cheap, so on the main thread) ----------------------------------------------------------------

        def _set_columns(self, names: Sequence[str], cursor: str | None = None) -> None:
            self.view = self.view.select_columns(names)
            self.grid.set_columns(self.view, cursor)
            self._show_status()

        def action_pick_columns(self) -> None:
            if not self.view.all_columns:
                return

            def chosen(names: list[str] | None) -> None:
                if names is not None and names != self.view.columns:
                    self._set_columns(names)

            self.push_screen(
                ColumnPicker(self.view.all_columns, self.view.columns), chosen
            )

        def action_hide_column(self) -> None:
            names = self.view.columns
            if not names:
                return
            if len(names) == 1:
                self.notice = "cannot hide the last column"
                self._show_status()
                return
            index = self.grid.cursor_col
            self._set_columns(names[:index] + names[index + 1 :])

        def action_move_column(self, direction: int) -> None:
            names = self.view.columns
            index = self.grid.cursor_col
            other = index + direction
            if not names or not 0 <= other < len(names):
                return
            moved = names[index]
            names[index], names[other] = names[other], names[index]
            self._set_columns(names, moved)

        @on(Input.Submitted, "#filter")
        def _filter_submitted(self, event: Input.Submitted) -> None:
            text = event.value
            self.grid.focus()
            self._query(lambda view: view.filtered(text))

        @on(ArrowGrid.HeaderClicked)
        def _header_clicked(self, event: ArrowGrid.HeaderClicked) -> None:
            keys = dict(self.view.sort_keys)
            descending = (
                keys.get(event.column) == "ascending"
            )  # a second click on the same column reverses it
            self._query(lambda view: view.sorted(event.column, descending))

    return ArrowGrid, BrowserApp, ColumnPicker


def __getattr__(name: str) -> Any:
    """``BrowserApp``, ``ArrowGrid`` and ``ColumnPicker`` exist once Textual does; asking for them without it raises ImportError."""
    classes = ("ArrowGrid", "BrowserApp", "ColumnPicker")
    if name in classes:
        return _build()[classes.index(name)]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
