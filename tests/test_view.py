"""TableView: filtered, sorted, windowed views over Arrow tables."""

import time

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pytest

import gribtoarrow
from gribtoarrow import TableView, _view
from gribtoarrow._filter import FilterError


@pytest.fixture()
def table():
    return pa.table(
        {
            "variable": pa.array(["t", "u", "t", "v", None, "u"]).dictionary_encode(),
            "level": pa.array([500, 850, 1000, 850, None, 200], pa.int64()),
            "value": pa.array([1.5, None, 3.5, 4.0, 5.0, 0.5]),
            "name": ["a", "b", "c", "d", "e", "f"],
        }
    )


def test_accepts_the_arrow_inputs(table):
    batch = table.to_batches()[0]
    for data in (
        table,
        batch,
        pa.RecordBatchReader.from_batches(table.schema, [batch]),
        pl.from_arrow(table),
    ):
        view = TableView(data)
        assert view.num_rows == view.total_rows == 6
        assert view.schema.names == table.schema.names


def test_a_reader_is_read_with_to_table(table):
    class Reader:
        def to_table(self):
            return table

    assert TableView(Reader()).num_rows == 6


def test_rejects_other_objects():
    with pytest.raises(TypeError):
        TableView([1, 2, 3])


def test_attributes(table):
    view = TableView(table, filter="level > 300", sort=[("level", "descending")])
    assert view.total_rows == 6
    assert view.num_rows == 4
    assert len(view) == 4
    assert view.filter_text == "level > 300"
    assert view.sort_keys == (("level", "descending"),)
    assert view.source is table


def test_filtered_and_sorted_equal_arrow(table):
    view = TableView(table).filtered("level > 300").sorted("value", descending=True)
    expected = table.filter(pc.field("level") > 300).sort_by([("value", "descending")])
    assert view.window(0, 100).equals(expected)


def test_sort_matches_sort_by_for_all_columns(table):
    for column in table.schema.names:
        for descending in (False, True):
            order = "descending" if descending else "ascending"
            decoded = pa.table(
                {
                    n: pc.cast(table[n], table[n].type.value_type)
                    if pa.types.is_dictionary(table[n].type)
                    else table[n]
                    for n in table.schema.names
                }
            )
            expected = decoded.sort_by([(column, order)])
            got = TableView(table).sorted(column, descending).window(0, 100)
            assert (
                got.column("name").to_pylist() == expected.column("name").to_pylist()
            ), (column, order)


def test_nulls_sort_last_in_both_directions(table):
    ascending = TableView(table).sorted("level").window(0, 10)["level"].to_pylist()
    descending = (
        TableView(table)
        .sorted("level", descending=True)
        .window(0, 10)["level"]
        .to_pylist()
    )
    assert ascending == [200, 500, 850, 850, 1000, None]
    assert descending == [1000, 850, 850, 500, 200, None]
    by_variable = (
        TableView(table)
        .sorted("variable", descending=True)
        .window(0, 10)["variable"]
        .to_pylist()
    )
    assert by_variable == ["v", "u", "u", "t", "t", None]


def test_dictionary_columns_sort_by_value():
    table = pa.table(
        {
            "k": pa.DictionaryArray.from_arrays(
                pa.array([0, 1, 2], pa.int32()), pa.array(["z", "m", "a"])
            )
        }
    )
    assert TableView(table).sorted("k").window(0, 3)["k"].to_pylist() == ["a", "m", "z"]


def test_multi_key_append(table):
    view = TableView(table).sorted("level").sorted("variable", append=True)
    assert view.sort_keys == (("level", "ascending"), ("variable", "ascending"))
    again = view.sorted(
        "level", descending=True, append=True
    )  # direction changes in place
    assert again.sort_keys == (("level", "descending"), ("variable", "ascending"))
    replaced = view.sorted("value")
    assert replaced.sort_keys == (("value", "ascending"),)
    expected = table.sort_by([("level", "ascending"), ("name", "descending")])
    got = TableView(table).sorted("level").sorted("name", descending=True, append=True)
    assert got.window(0, 10)["name"].to_pylist() == expected["name"].to_pylist()


def test_multi_key_breaks_ties():
    table = pa.table({"a": [1, 1, 0, 1], "b": [3, 1, 9, 2]})
    view = TableView(table).sorted("a").sorted("b", append=True)
    assert view.window(0, 4)["b"].to_pylist() == [9, 1, 2, 3]


def test_the_source_is_never_changed(table):
    before = table.to_pylist()
    view = TableView(table).filtered("level > 300").sorted("value")
    view.window(0, 5)
    view.cells(0, 5)
    repr(view)
    view._repr_html_()
    assert table.to_pylist() == before
    assert view.source is table


def test_views_are_immutable(table):
    base = TableView(table)
    filtered = base.filtered("level > 300")
    sorted_view = filtered.sorted("level")
    assert base.num_rows == 6 and base.filter_text is None and base.sort_keys == ()
    assert filtered.num_rows == 4 and filtered.sort_keys == ()
    assert sorted_view.filter_text == "level > 300"
    assert filtered.filtered(None).num_rows == 6
    assert filtered.filtered("  ").num_rows == 6


def test_a_bad_filter_raises_and_changes_nothing(table):
    view = TableView(table).filtered("level > 300")
    with pytest.raises(FilterError):
        view.filtered("levl >")
    assert view.num_rows == 4


def test_unknown_sort_column(table):
    with pytest.raises(ValueError, match="unknown column"):
        TableView(table).sorted("nope")


def test_filter_keeping_the_sort(table):
    view = TableView(table).sorted("level", descending=True).filtered("variable == 'u'")
    assert view.window(0, 10)["name"].to_pylist() == ["b", "f"]


def test_empty_table():
    table = pa.table({"a": pa.array([], pa.int64()), "b": pa.array([], pa.string())})
    view = TableView(table).sorted("a").filtered("a > 1")
    assert view.num_rows == 0
    assert view.window(0, 10).num_rows == 0
    assert view.cells(0, 10) == []
    assert "0 rows" in repr(view)
    assert "<table>" in view._repr_html_()


def test_a_table_without_columns():
    view = TableView(pa.table({}))
    assert view.num_rows == 0
    assert view.cells(0, 5) == []
    repr(view)


def test_no_match_filter(table):
    view = TableView(table, filter="level > 1000000")
    assert view.num_rows == 0
    assert view.total_rows == 6
    assert view.window(0, 10).num_rows == 0
    assert view.sorted("level").num_rows == 0


def test_window_is_clamped(table):
    view = TableView(table)
    assert view.window(4, 100).num_rows == 2
    assert view.window(100, 200).num_rows == 0
    assert view.window(-5, 2).num_rows == 2
    assert view.window(3, 1).num_rows == 0
    assert view.sorted("level").window(100, 200).num_rows == 0
    assert view.sorted("level").window(-1, 3).num_rows == 3
    assert view.window(0, 6).schema == table.schema


def test_cells_are_text(table):
    cells = TableView(table).sorted("level").cells(0, 2)
    assert cells == [["u", "200", "0.5", "f"], ["t", "500", "1.5", "a"]]
    assert TableView(table).cells(4, 5) == [["null", "null", "5", "e"]]


def test_cells_truncate_long_text():
    table = pa.table({"s": ["x" * 100, "line1\nline2"]})
    cells = TableView(table).cells(0, 2, max_width=10)
    assert cells[0][0] == "x" * 9 + "…"
    assert "\n" not in cells[1][0]


def test_cells_format_timestamps_and_floats():
    import datetime

    table = pa.table(
        {
            "t": pa.array([datetime.datetime(2024, 1, 2, 3, 4, 5)], pa.timestamp("us")),
            "f": [1 / 3],
        }
    )
    assert TableView(table).cells(0, 1) == [["2024-01-02 03:04:05", "0.333333"]]


def test_repr_shows_schema_counts_and_head_and_tail():
    table = pa.table({"n": list(range(100)), "s": [f"row{i}" for i in range(100)]})
    text = repr(TableView(table).filtered("n >= 10"))
    assert "90 rows of 100" in text
    assert "n: int64" in text and "s: string" in text
    assert "row10" in text and "row14" in text and "row95" in text and "row99" in text
    assert "row50" not in text and "row9 " not in text


def test_repr_of_a_small_table_shows_every_row(table):
    text = repr(TableView(table))
    assert "6 rows" in text
    assert all(name in text for name in "abcdef")


def test_html_repr_is_escaped():
    table = pa.table({"<b>": ["<script>alert(1)</script>", "a&b"]})
    html = TableView(table)._repr_html_()
    assert "<script>" not in html
    assert "&lt;script&gt;" in html
    assert "&lt;b&gt;" in html
    assert "a&amp;b" in html


def test_a_real_file(resource):
    table = gribtoarrow.open(resource / "norway.grb").to_table()
    view = TableView(table)
    assert view.total_rows == table.num_rows
    text = repr(view)
    assert f"{table.num_rows:,} rows" in text
    for name in table.schema.names:
        assert name in text
    assert view._repr_html_().startswith("<div>")
    first = view.sorted(table.schema.names[0], descending=True)
    assert first.num_rows == table.num_rows


def test_big_table_is_fast_and_converts_only_the_window(monkeypatch):
    n = 5_000_000
    base = pa.array([(i * 7919) % 100_003 for i in range(10_000)], pa.int64())
    chunk = pa.chunked_array([base] * (n // 10_000))
    names = (
        pa.array(["a", "b", "c", "d"])
        .take(pa.array([i % 4 for i in range(10_000)]))
        .dictionary_encode()
    )
    table = pa.table({"x": chunk, "name": pa.chunked_array([names] * (n // 10_000))})
    assert table.num_rows == n

    whole = started = time.perf_counter()
    view = TableView(table, filter="x > 50000")
    filter_time = time.perf_counter() - started
    assert filter_time < 2

    started = time.perf_counter()
    ordered = view.sorted("x", descending=True)
    sort_time = time.perf_counter() - started
    assert sort_time < 5

    seen = []
    original = _view._to_pylist
    monkeypatch.setattr(
        _view, "_to_pylist", lambda array: (seen.append(len(array)), original(array))[1]
    )
    started = time.perf_counter()
    cells = ordered.cells(1_000_000, 1_000_040)
    window_time = time.perf_counter() - started
    assert window_time < 0.05
    assert len(cells) == 40
    assert seen and max(seen) <= 40
    assert ordered.window(0, 1).num_rows == 1
    assert time.perf_counter() - whole < 10


# ---- column selection -----------------------------------------------------------------------------------------------


def test_select_columns_order_and_counts(table):
    view = TableView(table)
    picked = view.select_columns(["value", "variable"])
    assert picked.columns == ["value", "variable"]
    assert picked.all_columns == table.schema.names
    assert picked.schema.names == ["value", "variable"]
    assert picked.num_rows == picked.total_rows == 6
    assert picked.window(0, 2).column_names == ["value", "variable"]
    assert picked.cells(0, 1) == [["1.5", "t"]]
    assert picked.source is table
    assert picked.select_columns(None).columns == table.schema.names
    assert view.select_columns(table.schema.names).columns == table.schema.names


def test_select_columns_is_zero_copy(table):
    window = TableView(table).select_columns(["level"]).window(0, 6)
    assert window["level"].chunk(0).buffers()[1].address == (
        table["level"].chunk(0).buffers()[1].address
    )


def test_hidden_columns_still_filter_and_sort(table):
    view = TableView(table).select_columns(["name"])
    filtered = view.filtered("level > 300")
    assert filtered.columns == ["name"]
    assert filtered.window(0, 10)["name"].to_pylist() == ["a", "b", "c", "d"]
    ordered = filtered.sorted("level", descending=True)
    assert ordered.window(0, 10)["name"].to_pylist() == ["c", "b", "d", "a"]
    assert ordered.sort_keys == (("level", "descending"),)
    # the columns survive later changes, and a selection made after the sort keeps its order
    assert ordered.filtered(None).columns == ["name"]
    again = TableView(table).sorted("level").select_columns(["name"])
    assert again.window(0, 3)["name"].to_pylist() == ["f", "a", "b"]


def test_repr_and_html_show_only_visible_columns(table):
    view = TableView(table).select_columns(["name", "level"])
    text = repr(view)
    assert "2 columns of 4" in text
    assert "name: string" in text and "level: int64" in text
    assert "value" not in text and "variable" not in text
    page = view._repr_html_()
    assert "<th>name</th><th>level</th>" in page
    assert "value" not in page and "variable" not in page


def test_select_columns_errors(table):
    view = TableView(table)
    with pytest.raises(ValueError, match="did you mean 'level'"):
        view.select_columns(["levl"])
    with pytest.raises(ValueError, match="unknown column 'zzz'"):
        view.select_columns(["name", "zzz"])
    with pytest.raises(ValueError, match="at least one"):
        view.select_columns([])
    with pytest.raises(ValueError, match="only be selected once"):
        view.select_columns(["name", "name"])


def test_select_columns_is_immutable(table):
    view = TableView(table, sort=[("level", "ascending")])
    picked = view.select_columns(["name"])
    assert picked is not view
    assert view.columns == table.schema.names
    assert picked.columns == ["name"]
    assert picked.sort_keys == view.sort_keys
    assert picked.num_rows == view.num_rows


def test_sorted_by_sets_replaces_and_removes_the_keys():
    table = pa.table({"a": [2, 1, 2, 1], "b": [1, 2, 3, 4]})
    view = TableView(table).sorted_by([("a", "ascending"), ("b", "descending")])
    assert view.sort_keys == (("a", "ascending"), ("b", "descending"))
    assert view.window(0, 4)["b"].to_pylist() == [4, 2, 3, 1]
    assert view.sorted_by([]).sort_keys == ()
    assert view.sorted_by([]).window(0, 4)["b"].to_pylist() == [1, 2, 3, 4]
    with pytest.raises(ValueError, match="unknown column"):
        view.sorted_by([("c", "ascending")])
    with pytest.raises(ValueError, match="once"):
        view.sorted_by([("a", "ascending"), ("a", "descending")])
    with pytest.raises(ValueError, match="sort order"):
        view.sorted_by([("a", "up")])
