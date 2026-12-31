"""`TableView`: an immutable, filtered and sorted view of an Arrow table, built for browsing.

The view keeps the source table untouched and an array of row indices (the rows that pass the filter, in sort order).
Asking for a window of rows slices or takes just those rows, and `cells` formats only those, so a view over millions
of rows is as cheap to scroll as one over a hundred. This module imports the standard library and pyarrow only.
"""

from __future__ import annotations

import datetime
import difflib
import html
from collections.abc import Iterable, Sequence
from typing import Any

import pyarrow as pa
import pyarrow.compute as _pc
import pyarrow.dataset as pads

from ._filter import FilterError, compile_filter

pc: Any = _pc  # the functions of pyarrow.compute are generated at import time, invisible to type checkers

__all__ = ["TableView"]  # (make_view is shared by the terminal browser and the widget)

#: rows shown at each end by ``repr`` and in notebooks
_PREVIEW_ROWS = 5


def _to_pylist(array: Any) -> list[Any]:
    """The only place values become Python objects (a seam for tests: it is only ever called with a window)."""
    return array.to_pylist()


def _to_table(data: Any) -> pa.Table:
    if isinstance(data, pa.Table):
        return data
    if isinstance(data, pa.RecordBatch):
        return pa.Table.from_batches([data])
    if isinstance(data, pa.RecordBatchReader):
        return data.read_all()
    if callable(getattr(data, "to_table", None)):  # a gribtoarrow reader
        return data.to_table()
    if hasattr(data, "__arrow_c_stream__"):
        from_stream = getattr(pa.RecordBatchReader, "from_stream", None)
        return (
            from_stream(data).read_all() if from_stream is not None else pa.table(data)
        )
    raise TypeError(
        f"cannot make a table view of {type(data).__name__}: expected a pyarrow Table, RecordBatch, "
        "RecordBatchReader, an object with __arrow_c_stream__ or a gribtoarrow reader"
    )


def _format(value: Any, max_width: int) -> str:
    if value is None:
        text = "null"
    elif isinstance(value, float):
        text = f"{value:.6g}"
    elif isinstance(value, datetime.datetime):
        text = value.isoformat(sep=" ")
    elif isinstance(value, bytes | bytearray):
        text = value.hex()
    else:
        text = str(value)
    text = " ".join(text.split("\n"))
    if len(text) > max_width:
        text = text[: max(max_width - 1, 0)] + "…"
    return text


def _decoded(column: pa.ChunkedArray | pa.Array) -> pa.ChunkedArray | pa.Array:
    if pa.types.is_dictionary(column.type):
        return column.cast(column.type.value_type)
    return column


class TableView:
    """
    A filtered, sorted, read-only view of a table.

    ``data`` is a ``pyarrow.Table``, ``RecordBatch`` or ``RecordBatchReader``, any object with ``__arrow_c_stream__``,
    or a gribtoarrow reader (its ``to_table()`` is called). ``filter`` is filter text (see ``gribtoarrow._filter``) and
    ``sort`` a sequence of ``(column, "ascending" | "descending")`` pairs.

    A view never changes: `filtered` and `sorted` return new views that share the source table. Nulls sort last in
    both directions. Raises `FilterError` (a ValueError) for filter text that cannot be compiled.
    """

    def __init__(
        self,
        data: Any,
        *,
        filter: str | None = None,
        sort: Iterable[tuple[str, str]] = (),
    ) -> None:
        self._source = _to_table(data)
        self._filter_text = (filter or "").strip() or None
        self._sort_keys = tuple((name, _direction(order)) for name, order in sort)
        self._columns: tuple[str, ...] | None = None
        for name, _ in self._sort_keys:
            self._check_column(name)
        self._selection = self._select(self._filter_text)
        self._order = self._sort(self._selection, self._sort_keys)

    # construction helpers -------------------------------------------------------------------------------------------

    def _derive(
        self,
        filter_text: str | None,
        sort_keys: tuple[tuple[str, str], ...],
        selection: Any = ...,
        columns: Any = ...,
        order: Any = ...,
    ) -> TableView:
        view = object.__new__(TableView)
        view._source = self._source
        view._filter_text = filter_text
        view._sort_keys = sort_keys
        view._columns = self._columns if columns is ... else columns
        view._selection = self._selection if selection is ... else selection
        view._order = (
            view._sort(view._selection, sort_keys) if order is ... else order
        )  # (a change of columns keeps the order: no sorting again)
        return view

    def _check_column(self, name: str) -> None:
        if name not in self._source.schema.names:
            raise ValueError(f"unknown column {name!r}")

    def _select(self, filter_text: str | None) -> pa.Array | None:
        """The indices of the rows that pass the filter (None: all of them)."""
        if filter_text is None:
            return None
        expression = compile_filter(filter_text, self._source.schema)
        if (
            self._source.num_rows == 0
        ):  # (scanning a table without batches is not safe in every pyarrow)
            return pa.array([], pa.uint64())
        try:
            mask = pads.dataset(self._source).to_table(columns={"keep": expression})[
                "keep"
            ]
        except (
            pa.ArrowInvalid,
            pa.ArrowNotImplementedError,
            pa.ArrowTypeError,
        ) as error:
            raise FilterError(
                f"the filter cannot be applied to this table: {error}"
            ) from error
        return pc.indices_nonzero(pc.fill_null(mask, False))

    def _sort(
        self, selection: pa.Array | None, keys: tuple[tuple[str, str], ...]
    ) -> pa.Array | None:
        """The final row order: the selection, sorted (None: the source order)."""
        if not keys:
            return selection
        names = list(dict.fromkeys(name for name, _ in keys))
        columns = self._source.select(names)
        if selection is not None:
            columns = columns.take(selection)
        columns = pa.table(
            {name: _decoded(columns[name]) for name in names}
        )  # dictionary order is by value
        order = pc.sort_indices(columns, sort_keys=list(keys), null_placement="at_end")
        return order if selection is None else selection.take(order)

    # properties -----------------------------------------------------------------------------------------------------

    @property
    def schema(self) -> pa.Schema:
        """The schema of the visible columns, in display order."""
        return self._visible().schema

    @property
    def columns(self) -> list[str]:
        """The names of the visible columns, in display order."""
        return list(self.schema.names)

    @property
    def all_columns(self) -> list[str]:
        """The names of every column of the source table, whether visible or not."""
        return list(self._source.schema.names)

    @property
    def source(self) -> pa.Table:
        """The table the view was made from, with all its columns (never modified)."""
        return self._source

    @property
    def total_rows(self) -> int:
        return self._source.num_rows

    @property
    def num_rows(self) -> int:
        """Rows that pass the filter."""
        if self._order is not None:
            return len(self._order)
        return self._source.num_rows

    @property
    def filter_text(self) -> str | None:
        return self._filter_text

    @property
    def sort_keys(self) -> tuple[tuple[str, str], ...]:
        """``(column, "ascending" | "descending")`` pairs, the main key first."""
        return self._sort_keys

    def __len__(self) -> int:
        return self.num_rows

    # derived views --------------------------------------------------------------------------------------------------

    def filtered(self, text: str | None) -> TableView:
        """A view with this filter (None or blank removes it), keeping the sort. Raises `FilterError`."""
        text = (text or "").strip() or None
        if text == self._filter_text:
            return self
        return self._derive(text, self._sort_keys, selection=self._select(text))

    def select_columns(self, names: Sequence[str] | None) -> TableView:
        """
        A view showing only these columns, in this order (None: all the columns, in source order). Filters and sort
        keys keep working on the whole table, so they may use hidden columns. Raises ValueError for an unknown or
        repeated name, or for an empty selection.
        """
        if names is None:
            return self._derive(
                self._filter_text, self._sort_keys, columns=None, order=self._order
            )
        names = tuple(names)
        if not names:
            raise ValueError("at least one column must be selected")
        known = self._source.schema.names
        for name in names:
            if name not in known:
                close = difflib.get_close_matches(name, known, n=3) or [
                    n for n in known if n.lower() == name.lower()
                ]
                hint = (
                    "; did you mean " + " or ".join(repr(c) for c in close) + "?"
                    if close
                    else ""
                )
                raise ValueError(f"unknown column {name!r}{hint}")
        if len(set(names)) != len(names):
            raise ValueError("a column can only be selected once")
        return self._derive(
            self._filter_text,
            self._sort_keys,
            columns=None if list(names) == known else names,
            order=self._order,
        )

    def sorted(
        self, column: str, descending: bool = False, *, append: bool = False
    ) -> TableView:
        """
        A view sorted by ``column``. With ``append`` the column becomes a further (lower) key after the existing
        ones; otherwise it replaces them. A column that is already a key changes direction in place.
        """
        self._check_column(column)
        key = (column, "descending" if descending else "ascending")
        if append:
            keys = tuple(
                key if name == column else (name, order)
                for name, order in self._sort_keys
            )
            if column not in [name for name, _ in keys]:
                keys += (key,)
        else:
            keys = (key,)
        return self._derive(self._filter_text, keys)

    def sorted_by(self, keys: Iterable[tuple[str, str]]) -> TableView:
        """
        A view sorted by these ``(column, "ascending" | "descending")`` keys, the main key first (an empty sequence
        removes the sort). Raises ValueError for an unknown or repeated column or a bad direction.
        """
        keys = tuple((name, _direction(order)) for name, order in keys)
        for name, _ in keys:
            self._check_column(name)
        if len({name for name, _ in keys}) != len(keys):
            raise ValueError("a column can only be a sort key once")
        return self._derive(self._filter_text, keys)

    # rows -----------------------------------------------------------------------------------------------------------

    def _visible(self) -> pa.Table:
        """The source with only the visible columns (zero-copy)."""
        if self._columns is None:
            return self._source
        return self._source.select(list(self._columns))

    def window(self, start: int, stop: int) -> pa.Table:
        """Rows ``start`` to ``stop`` of the view, visible columns only, as a table (clamped to the view)."""
        start = max(0, min(start, self.num_rows))
        stop = max(start, min(stop, self.num_rows))
        visible = self._visible()
        if self._order is None:
            return visible.slice(start, stop - start)
        return visible.take(self._order.slice(start, stop - start))

    def cells(self, start: int, stop: int, max_width: int = 40) -> list[list[str]]:
        """Rows ``start`` to ``stop`` as text, one list of cell strings per row. Only these rows are converted."""
        window = self.window(start, stop)
        columns = [
            [_format(value, max_width) for value in _to_pylist(column)]
            for column in window.columns
        ]
        return (
            [list(row) for row in zip(*columns, strict=True)]
            if columns
            else [[] for _ in range(window.num_rows)]
        )

    # display --------------------------------------------------------------------------------------------------------

    def _preview(self) -> tuple[list[list[str]], list[list[str]], int]:
        n = self.num_rows
        if n <= 2 * _PREVIEW_ROWS:
            return self.cells(0, n), [], 0
        return (
            self.cells(0, _PREVIEW_ROWS),
            self.cells(n - _PREVIEW_ROWS, n),
            n - 2 * _PREVIEW_ROWS,
        )

    def _description(self) -> str:
        text = f"{self.num_rows:,} rows"
        if self._filter_text is not None:
            text += f" of {self.total_rows:,}"
        text += f", {len(self.schema.names)} columns"
        if self._columns is not None:
            text += f" of {len(self._source.schema.names)}"
        if self._filter_text is not None:
            text += f"; filter: {self._filter_text}"
        if self._sort_keys:
            text += "; sorted by " + ", ".join(
                f"{n} {'desc' if o == 'descending' else 'asc'}"
                for n, o in self._sort_keys
            )
        return text

    def __repr__(self) -> str:
        head, tail, hidden = self._preview()
        names = list(self.schema.names)
        rows = head + ([["..."] * len(names)] if hidden else []) + tail
        widths = [
            max([len(name), *(len(row[i]) for row in rows)])
            for i, name in enumerate(names)
        ]
        lines = [f"TableView({self._description()})"]
        lines += [f"  {name}: {self.schema.field(name).type}" for name in names]
        if names:
            lines.append(
                "  "
                + "  ".join(
                    name.ljust(w) for name, w in zip(names, widths, strict=True)
                )
            )
            lines += [
                "  "
                + "  ".join(cell.ljust(w) for cell, w in zip(row, widths, strict=True))
                for row in rows
            ]
        return "\n".join(lines)

    def widget(self, **kwargs: Any) -> Any:
        """The interactive notebook widget on this view: ``gribtoarrow.table_widget(self, **kwargs)``."""
        from ._notebook import table_widget

        return table_widget(self, **kwargs)

    def _repr_html_(self) -> str:
        head, tail, hidden = self._preview()
        esc = html.escape

        def row(cells: list[str], tag: str = "td") -> str:
            return (
                "<tr>"
                + "".join(f"<{tag}>{esc(cell)}</{tag}>" for cell in cells)
                + "</tr>"
            )

        names = list(self.schema.names)
        body = [row(cells) for cells in head]
        if hidden:
            body.append(
                f'<tr><td colspan="{max(len(names), 1)}">... {hidden:,} more rows ...</td></tr>'
            )
        body += [row(cells) for cells in tail]
        types = row([str(self.schema.field(name).type) for name in names], "th")
        return (
            f"<div><p>{esc(self._description())}</p><table><thead>{row(names, 'th')}{types}</thead>"
            f"<tbody>{''.join(body)}</tbody></table></div>"
        )


def make_view(
    data: Any,
    *,
    columns: Sequence[str] | None = None,
    filter: str | None = None,
    sort: Iterable[tuple[str, str]] = (),
    to_table_kwargs: dict[str, Any] | None = None,
) -> TableView:
    """
    The `TableView` that ``browse`` and ``table_widget`` show: ``data`` may be a view, a table-like or a gribtoarrow
    reader (decoded with ``to_table(**to_table_kwargs)``). Extra keyword arguments are only valid for a reader.
    """
    kwargs = to_table_kwargs or {}
    if isinstance(data, TableView):
        if kwargs:
            raise TypeError("keyword arguments are only used when browsing a reader")
        view = data
    elif callable(getattr(data, "to_table", None)):
        view = TableView(data.to_table(**kwargs))
    else:
        if kwargs:
            raise TypeError("keyword arguments are only used when browsing a reader")
        view = TableView(data)
    if filter is not None:
        view = view.filtered(filter)
    sort = tuple(sort)
    if sort:
        view = view.sorted_by(sort)
    if columns is not None:
        view = view.select_columns(columns)
    return view


def _direction(order: str | bool) -> str:
    if order in ("ascending", "descending"):
        return order
    raise ValueError(f"sort order must be 'ascending' or 'descending', not {order!r}")
