"""A table widget for Jupyter, VS Code, Colab and marimo: scroll, filter and sort millions of rows.

Needs anywidget (``pip install 'gribtoarrow[notebook]'``), imported only when a widget is built, so importing this
module (or the package) works without it. The browser holds no table: it asks Python for the rows in and around its
viewport (custom messages, not traits, so scrolling does not fill the saved widget state) and draws them. Filtering and
sorting are done by `TableView`, so they are the same code, with the same filter language, as the terminal browser.
The grid itself is plain JavaScript in ``_notebook.js`` (no build step, no network).
"""

from __future__ import annotations

import functools
import sys
from collections.abc import Iterable, Sequence
from importlib import resources
from typing import Any

import pyarrow as pa

from ._filter import FilterError
from ._view import TableView, make_view

__all__ = ["table_widget"]

_INSTALL_HINT = "pip install 'gribtoarrow[notebook]'"
#: most rows sent in one reply
_MAX_ROWS = 1000
#: the longest cell text sent (the browser cuts it to the column width and shows all of it as a tooltip)
_CELL_WIDTH = 200
_ROW_HEIGHT = 24
_PAGE_ROWS = 15


def _require_anywidget() -> None:
    try:
        import anywidget  # noqa: F401
    except ImportError as error:
        raise ImportError(
            f"the notebook table widget needs anywidget: {_INSTALL_HINT}"
        ) from error


def _in_notebook() -> bool:
    """True inside a Jupyter kernel or a marimo notebook (decided without importing either of them)."""
    marimo = sys.modules.get("marimo")
    if marimo is not None:
        try:
            if marimo.running_in_notebook():
                return True
        except Exception:
            pass
    ipython = sys.modules.get("IPython")
    if ipython is None:
        return False
    try:
        shell = ipython.get_ipython()
    except Exception:
        return False
    if shell is None:
        return False
    return type(shell).__name__ == "ZMQInteractiveShell" or "IPKernelApp" in getattr(
        shell, "config", {}
    )


def table_widget(
    data: Any,
    *,
    columns: Sequence[str] | None = None,
    filter: str | None = None,
    sort: Iterable[tuple[str, str]] = (),
    page_rows: int | None = None,
    **to_table_kwargs: Any,
) -> Any:
    """
    An interactive table for a notebook cell: scroll, filter (the filter language of the terminal browser), click
    a header to sort (shift-click adds a key) and choose the columns. Millions of rows are fine: the browser only
    receives the rows it shows.

    ``data`` is a table, RecordBatch, RecordBatchReader, any object with ``__arrow_c_stream__``, a `TableView` or
    a gribtoarrow reader (decoded with ``to_table(**to_table_kwargs)``). ``columns``, ``filter`` and ``sort``
    (pairs of ``(column, "ascending" | "descending")``) are the state to start with, ``page_rows`` the number of rows
    the grid shows without scrolling (15 if None). The widget's traits ``filter``, ``sort`` and ``visible_columns``
    can be read and set from Python. Raises ImportError when anywidget is not installed, ValueError for an unknown
    column and FilterError for a filter that cannot be compiled.
    """
    _require_anywidget()
    view = make_view(
        data,
        columns=columns,
        filter=filter,
        sort=sort,
        to_table_kwargs=to_table_kwargs,
    )
    return _build()(view, page_rows=page_rows)


@functools.lru_cache(maxsize=1)
def _build() -> type:
    """Define the widget class (once, and only when anywidget is there)."""
    _require_anywidget()
    import anywidget
    import traitlets

    esm = resources.files("gribtoarrow").joinpath("_notebook.js").read_text("utf-8")

    class TableWidget(anywidget.AnyWidget):
        """A `TableView` shown as a scrolling grid (see `table_widget`)."""

        _esm = esm

        # state the user can read and set (and that is saved with the notebook)
        filter = traitlets.Unicode("").tag(sync=True)
        sort = traitlets.List(traitlets.List(traitlets.Unicode())).tag(sync=True)
        visible_columns = traitlets.List(traitlets.Unicode()).tag(sync=True)

        # state for the browser
        all_columns = traitlets.List(traitlets.Unicode()).tag(sync=True)
        columns = traitlets.List(traitlets.Unicode()).tag(sync=True)
        types = traitlets.List(traitlets.Unicode()).tag(sync=True)
        num_rows = traitlets.Int(0).tag(sync=True)
        total_rows = traitlets.Int(0).tag(sync=True)
        description = traitlets.Unicode("").tag(sync=True)
        error = traitlets.Unicode("").tag(sync=True)
        busy = traitlets.Bool(False).tag(sync=True)
        version = traitlets.Int(0).tag(sync=True)
        row_height = traitlets.Int(_ROW_HEIGHT).tag(sync=True)
        page_rows = traitlets.Int(_PAGE_ROWS).tag(sync=True)

        _ready = False  # (the traits set by the constructor are not changes to apply)

        def __init__(self, view: TableView, page_rows: int | None = None) -> None:
            self._view = view
            self._quiet = False
            extra = {} if page_rows is None else {"page_rows": max(1, int(page_rows))}
            super().__init__(**self._state(view), **extra)
            self.on_msg(self._on_message)
            self._ready = True

        @property
        def view(self) -> TableView:
            """The `TableView` the grid shows now (filtered, sorted, with the chosen columns)."""
            return self._view

        # state --------------------------------------------------------------------------------------------------

        @staticmethod
        def _state(view: TableView) -> dict[str, Any]:
            return {
                "filter": view.filter_text or "",
                "sort": [list(key) for key in view.sort_keys],
                "visible_columns": view.columns,
                "all_columns": view.all_columns,
                "columns": view.columns,
                "types": [str(field.type) for field in view.schema],
                "num_rows": view.num_rows,
                "total_rows": view.total_rows,
                "description": view._description(),
            }

        def _show(self, view: TableView) -> None:
            """Make this the view: send its state to the browser and have it fetch its rows again."""
            self._view = view
            self._quiet = True  # (the traits already say what the user asked for)
            try:
                with self.hold_sync():
                    for name, value in self._state(view).items():
                        if name not in ("filter", "sort", "visible_columns"):
                            setattr(self, name, value)
                    self.error = ""
                    self.busy = False
                    self.version += 1
            finally:
                self._quiet = False

        def _fail(self, message: str, revert: str | None = None) -> None:
            self._quiet = True
            try:
                with self.hold_sync():
                    if revert is not None:  # (a trait set to something unusable)
                        setattr(self, revert, self._state(self._view)[revert])
                    self.error = message
                    self.busy = False
            finally:
                self._quiet = False

        def _apply(self, trait: str, change: Any) -> None:
            if not self._ready or self._quiet:
                return
            self.busy = True
            try:
                view = self._view
                if trait == "filter":
                    view = view.filtered(change["new"])
                elif trait == "sort":
                    view = view.sorted_by(
                        (name, order) for name, order in change["new"]
                    )
                else:
                    view = view.select_columns(change["new"])
            except (FilterError, ValueError, TypeError, NotImplementedError, pa.ArrowException) as error:
                # (pyarrow cannot sort some types, such as lists: ArrowTypeError / ArrowNotImplementedError)
                # a bad filter stays in its trait (the user is still typing it); the others go back
                self._fail(str(error), None if trait == "filter" else trait)
                return
            self._show(view)

        @traitlets.observe("filter")
        def _filter_changed(self, change: Any) -> None:
            self._apply("filter", change)

        @traitlets.observe("sort")
        def _sort_changed(self, change: Any) -> None:
            self._apply("sort", change)

        @traitlets.observe("visible_columns")
        def _columns_changed(self, change: Any) -> None:
            self._apply("visible_columns", change)

        # rows ---------------------------------------------------------------------------------------------------

        def _on_message(self, _widget: Any, content: Any, _buffers: Any) -> None:
            if not isinstance(content, dict) or content.get("type") != "rows":
                return
            try:
                start, stop = int(content["start"]), int(content["stop"])
            except (KeyError, TypeError, ValueError, OverflowError):
                return
            start = max(0, min(start, self._view.num_rows))
            stop = max(start, min(stop, start + _MAX_ROWS, self._view.num_rows))
            self.send(
                {
                    "type": "rows",
                    "start": start,
                    "cells": self._view.cells(start, stop, _CELL_WIDTH),
                    "request": content.get("request"),
                    "version": self.version,
                }
            )

        # display ------------------------------------------------------------------------------------------------

        def _repr_mimebundle_(self, **kwargs: Any) -> Any:
            """The widget, and for viewers that cannot run it (a saved notebook on GitHub) a static table."""
            bundle = super()._repr_mimebundle_(**kwargs)
            data = dict(bundle[0] if isinstance(bundle, tuple) else bundle or {})
            data["text/plain"] = repr(self._view)
            data["text/html"] = self._view._repr_html_()
            return data

    return TableWidget
