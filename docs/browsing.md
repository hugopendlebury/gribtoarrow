# Browsing a table in the terminal

`gribtoarrow` can open decoded rows (or a header-only listing of the messages) in an interactive terminal table:
scroll millions of rows, filter them and sort by any column. Only the rows on screen are ever turned into text, so
a table of tens of millions of rows is as quick to scroll as a small one.

```
pip install 'gribtoarrow[tui]'      # adds Textual
```

## From Python

```python
import gribtoarrow

ds = gribtoarrow.open("forecast.grib2")
ds.browse()                         # decodes the values (to_table) and opens the browser
ds.where(shortName="2t").browse()   # any reader, any where() selection
```

Keyword arguments go to `to_table`, for example `ds.browse(h3_resolution=5)`.

Without a terminal there is `TableView`, the filtered and sorted view that the browser is built on. It is plain pyarrow:

```python
from gribtoarrow import TableView

view = TableView(ds.to_table())                 # a Table, RecordBatch, RecordBatchReader or any Arrow stream
view = view.filtered("Values > 280 and shortName == '2t'").sorted("Values", descending=True)
view.num_rows, view.total_rows                  # rows kept, rows in the source
view.window(0, 20)                              # a pyarrow Table of the first 20 rows of the view
print(view)                                     # schema, row count, first and last five rows (a table in notebooks)
```

`view.select_columns(["Values", "shortName"])` shows only these columns, in this order (`view.columns`, `view.all_columns`;
`None` shows all). Filters and sort keys still use hidden columns, and nothing is copied. From Python,
`ds.browse(columns=[...], filter="...")` starts the browser with them.

A view never changes its source; `filtered`, `sorted` and `select_columns` return new views. Nulls sort last in both directions.

## From the command line

```
gribtoarrow view forecast.grib2                       # one row per message (headers only, nothing decoded)
gribtoarrow view forecast.grib2 --values              # the decoded values, one row per grid point
gribtoarrow view forecast.grib2 --where shortName=2t --values --filter "Values > 280"
gribtoarrow view forecast.grib2 --values --columns shortName,Values   # only these columns, in this order
```

`--where`, `--limit` and `--strict` work as for `info` and `convert`. `--columns` takes comma separated names. The default
view has one row per message with the columns `file`, `field`, `variable`, `level_type`, `level`, `step`, `start_step`,
`step_type`, `valid_time`, `reference_time`, `member`, `units` and `grid_id`; the decoded columns (`shortName`,
`typeOfLevel`, `Latitudes`, `Longitudes`, `Values`, ...) need `--values`. An unknown name exits with status 2 and the
closest match, or "(available with --values)" when the name is a decoded column. The checks run in this order: a
missing input file (status 3), `--columns` (status 2, so bad names are reported even without Textual), then a missing
Textual (status 1, `missing_extra`).

## Filter syntax

```
level > 500 and variable in ("t", "u")
not (step == 0 or valid_time >= "2024-01-02")
shortName contains "t" and Values is not null
`my column` != 3
```

| Form | Meaning |
| --- | --- |
| `col OP value` | `==` (or `=`), `!=`, `<`, `<=`, `>`, `>=` |
| `col in (v1, v2, ...)` | one of the values (the list may not be empty) |
| `col is null`, `col is not null` | missing or present |
| `col contains "x"`, `startswith`, `endswith` | text columns, case sensitive |
| `a and b`, `a or b`, `not a`, `( ... )` | `not` binds tightest, then `and`, then `or` |
| `plain words` | free text: a case-insensitive substring match over every text column |

Column names are letters, digits, `_` and `.`; put any other name in back-quotes. Values are numbers, `"text"` or
`'text'` (escape a quote with a backslash), `true` and `false`. A value is converted to the column's type, so text
works for timestamps (`valid_time > "2024-01-02T06:00"`, taken as UTC without an offset), and an integer column can be
compared with a float. A comparison with a missing value is not true, so `level > 1` leaves out rows where `level` is
null; use `is null` to find them. Keywords are case-insensitive. Nothing is evaluated as Python.

A mistake is reported with its position, and an unknown column with the closest match
(`unknown column 'levl'; did you mean 'level'?`).

## Keys

| Key | Action |
| --- | --- |
| `/` | focus the filter box |
| `Enter` | apply the filter (and go back to the table) |
| `Esc` | clear the filter |
| `s` / `S` | sort by the column under the cursor, ascending / descending |
| `c` | choose the columns: a checklist of all of them (the search box has the focus, so type to narrow; `Down` or `Tab` moves to the list, where `Space` toggles; `Ctrl+A` checks and `Ctrl+N` unchecks the listed columns; `Enter` applies, `Esc` cancels; at least one must stay) |
| `H` | hide the column under the cursor |
| `[` / `]` | move the column under the cursor left / right |
| click a header | sort by that column; click again to reverse |
| arrows, `PageUp`, `PageDown`, `Home`, `End` | move the cursor |
| `q` | quit |

The status line shows `N of M rows` (and `N of M columns` when some are hidden; a sort on a hidden column stays active
and is marked `(hidden)`), or the filter error; a filter that does not parse leaves the rows as they were.
Filtering and sorting run in a background thread, so the screen stays responsive on large tables.
