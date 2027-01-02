"""
The ``gribtoarrow`` command line tool: ``info``, ``convert``, ``points`` and ``describe``.

Every command reads GRIB (or Zarr) through `gribtoarrow.open`, applies the same ``--where`` selection, and writes a
table as CSV, JSON, JSON lines, Parquet, Arrow IPC or aligned text. Each output has a ``file`` column first, so the
output of several inputs can be told apart.

    gribtoarrow info forecast.grib2 --where variable=2t,tp
    gribtoarrow convert forecast.grib2 -o temperature.parquet --where variable=2t --limit 1000
    gribtoarrow points forecast.grib2 --locations stations.csv --nearest valid -o values.csv
    gribtoarrow describe points forecast.grib2 --locations stations.csv
"""

from __future__ import annotations

import argparse
import csv
import dataclasses
import datetime
import io
import json
import math
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, NoReturn, TypeVar

import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.parquet as pa_parquet
from pyarrow import feather

import gribtoarrow
from gribtoarrow._filter import FilterError
from gribtoarrow._view import TableView

EXIT_OK = 0
EXIT_ERROR = 1  # anything else: an output problem, an unexpected error
EXIT_USAGE = 2  # a bad option or value (argparse also exits 2)
EXIT_INPUT = 3  # a missing or unreadable input
EXIT_NO_MATCH = 4  # --where matched nothing, with --strict
EXIT_WARNING = 5  # summary --fail-on-warning found a warning

_EXTENSIONS = {
    ".csv": "csv",
    ".json": "json",
    ".jsonl": "jsonl",
    ".ndjson": "jsonl",
    ".parquet": "parquet",
    ".pq": "parquet",
    ".arrow": "arrow",
    ".feather": "arrow",
    ".ipc": "arrow",
}
_FORMATS = ("table", "csv", "json", "jsonl", "parquet", "arrow")
_BINARY_FORMATS = ("parquet", "arrow")

# Keys whose values are always text, so "10u" stays a string and is not read as a number.
_STRING_KEYS = frozenset({"variable", "level_type", "shortName", "typeOfLevel"})
_TIME_KEYS = frozenset({"valid_time", "reference_time"})

_INFO_FIELDS: list[tuple[str, pa.DataType]] = [
    ("file", pa.string()),
    ("field", pa.int64()),
    ("variable", pa.string()),
    ("level_type", pa.string()),
    ("level", pa.float64()),
    ("step", pa.int64()),
    ("start_step", pa.int64()),
    ("step_type", pa.string()),
    ("valid_time", pa.timestamp("us")),
    ("reference_time", pa.timestamp("us")),
    ("member", pa.int64()),
    ("units", pa.string()),
    ("grid_id", pa.string()),
]
_INFO_FIELD_NAMES = frozenset(name for name, _ in _INFO_FIELDS)

# The columns of `convert`. Used for an empty result, so it has the same columns as a non-empty one.
_CONVERT_SCHEMA = pa.schema(
    [
        ("file", pa.string()),
        ("message_id", pa.int64()),
        ("shortName", pa.dictionary(pa.int8(), pa.string())),
        ("parameterId", pa.int32()),
        ("step", pa.int64()),
        ("startStep", pa.int64()),
        ("level", pa.int64()),
        ("typeOfLevel", pa.dictionary(pa.int8(), pa.string())),
        ("datetime", pa.timestamp("us")),
        ("Latitudes", pa.float64()),
        ("Longitudes", pa.float64()),
        ("Values", pa.float64()),
    ]
)


# The identifying columns that `points` writes before the located columns.
_POINT_ID_FIELDS = [
    pa.field("message_id", pa.int64()),
    pa.field("shortName", pa.dictionary(pa.int8(), pa.string())),
    pa.field("step", pa.int64()),
    pa.field("startStep", pa.int64()),
    pa.field("level", pa.int64()),
    pa.field("typeOfLevel", pa.dictionary(pa.int8(), pa.string())),
]

_LOCATION_ERRORS = (
    gribtoarrow.NoSuchLocationsFileException,
    gribtoarrow.InvalidCSVException,
    gribtoarrow.InvalidSchemaException,
)

_T = TypeVar("_T")


class CliError(Exception):
    """A problem with the command line or the inputs, reported without a traceback."""

    def __init__(
        self, message: str, *, code: str = "error", status: int = EXIT_ERROR
    ) -> None:
        super().__init__(message)
        self.code = code
        self.status = status


def _usage(message: str) -> CliError:
    return CliError(message, code="usage", status=EXIT_USAGE)


# ---------------------------------------------------------------------------
# selection
# ---------------------------------------------------------------------------


def _parse_value(key: str, text: str) -> Any:
    if key in _STRING_KEYS:
        return text
    if key in _TIME_KEYS:
        try:
            return datetime.datetime.fromisoformat(text)
        except ValueError as error:
            raise _usage(f"{key}: {text!r} is not an ISO 8601 date or time") from error
    for convert in (int, float):
        try:
            return convert(text)
        except ValueError:
            pass
    return text


def parse_where(items: Sequence[str] | None) -> dict[str, Any]:
    """Turn ``KEY=VALUE[,VALUE...]`` options into the keyword arguments of ``FieldReader.where``."""
    selection: dict[str, Any] = {}
    for item in items or ():
        key, separator, raw = item.partition("=")
        if not separator or not key or not raw:
            raise _usage(f"--where expects KEY=VALUE, got {item!r}")
        if key in selection:
            raise _usage(
                f"--where {key} is given more than once; list the values with commas instead"
            )
        values = [_parse_value(key, text) for text in raw.split(",")]
        selection[key] = values[0] if len(values) == 1 else values
    return selection


def _check_match(fields_kept: int, args: argparse.Namespace) -> None:
    """Warn (or, with --strict, fail) when a --where selection kept no field.

    This counts fields, not rows: a header-only locations file keeps its fields, so it is not "no match".
    """
    if fields_kept or not args.where:
        return
    message = "--where matched nothing: check the key names and values"
    if args.strict:
        raise CliError(message, code="no_match", status=EXIT_NO_MATCH)
    print(f"gribtoarrow: warning: {message}", file=sys.stderr)


def _apply_limit(table: pa.Table, limit: int | None) -> pa.Table:
    if limit is None or table.num_rows <= limit:
        return table
    print(
        f"gribtoarrow: note: showing {limit} of {table.num_rows} rows (--limit)",
        file=sys.stderr,
    )
    return table.slice(0, limit)


# ---------------------------------------------------------------------------
# reading
# ---------------------------------------------------------------------------


def _unreadable(path: str, error: Exception) -> CliError:
    return CliError(
        f"cannot read {path}: {error}", code="unreadable_input", status=EXIT_INPUT
    )


def _read(path: str, action: Callable[[], _T], *, points: bool = False) -> _T:
    """Run an action that reads the input (decoding happens here) and map its errors to exit status 3.

    With ``points``, a ValueError is a bad option value (``--neighbours 0``, ``--interpolate idw`` with one
    neighbour), so it is a usage error, and a locations file the library can't read is reported as such.
    """
    try:
        return action()
    except _LOCATION_ERRORS as error:
        raise CliError(
            f"cannot read the locations file: {error}",
            code="bad_locations",
            status=EXIT_INPUT,
        ) from error
    except ValueError as error:
        if points:
            raise _usage(str(error)) from error
        raise
    except (gribtoarrow.GribException, gribtoarrow.RangeRequestError, OSError) as error:
        raise _unreadable(path, error) from error


def _open(path: str, selection: dict[str, Any]) -> Any:
    if not (
        path.startswith(("http://", "https://", "s3://", "gs://"))
        or Path(path).exists()
    ):
        raise CliError(f"no such file: {path}", code="no_such_file", status=EXIT_INPUT)
    try:
        reader = gribtoarrow.open(path)
    except (gribtoarrow.GribException, ValueError) as error:
        raise _unreadable(path, error) from error
    return reader.where(**selection) if selection else reader


def _info_schema(keys: Sequence[str]) -> pa.Schema:
    return pa.schema([*_INFO_FIELDS, *((key, pa.string()) for key in keys)])


def _key_text(field: Any, key: str) -> str | None:
    lookup = getattr(
        field, "try_get_key", None
    )  # GRIB fields only; Zarr fields have no eccodes keys
    value = lookup(key) if lookup is not None else None
    return None if value is None else str(value)


def _info_table(path: str, selection: dict[str, Any], keys: Sequence[str]) -> pa.Table:
    rows = []
    try:
        for number, field in enumerate(_open(path, selection), start=1):
            row: dict[str, Any] = {
                "file": path,
                "field": number,
                "variable": field.variable,
                "level_type": field.level_type,
                "level": field.level,
                "step": field.step,
                "start_step": field.start_step,
                "step_type": field.step_type,
                "valid_time": field.valid_time,
                "reference_time": field.reference_time,
                "member": field.member,
                "units": field.units,
                "grid_id": field.grid_id,
            }
            for key in keys:
                row[key] = _key_text(field, key)
            rows.append(row)
    except gribtoarrow.GribException as error:
        raise _unreadable(path, error) from error
    return pa.Table.from_pylist(rows, schema=_info_schema(keys))


def _combine(paths: Sequence[str], tables: Sequence[pa.Table]) -> pa.Table:
    """One table for all inputs, with the ``file`` column first."""
    with_file = [
        table.add_column(0, "file", pa.array([path] * table.num_rows, pa.string()))
        for path, table in zip(paths, tables, strict=True)
    ]
    return pa.concat_tables(with_file, promote_options="permissive")


def _points_reader(
    path: str, selection: dict[str, Any], args: argparse.Namespace
) -> Any:
    locations = _locations_path(args)
    if args.model_height is not None and "://" not in args.model_height and not Path(args.model_height).exists():
        raise CliError(f"no such file: {args.model_height} (--model-height)", code="no_such_file", status=EXIT_INPUT)
    return _open(path, selection).with_locations(
        str(locations),
        nearest=args.nearest,
        max_distance=args.max_distance,
        neighbours=args.neighbours,
        interpolate=args.interpolate,
        local_time=args.local_time,
        height=args.height,
        model_height=args.model_height,
        lapse_rate=args.lapse_rate,
    )


def _locations_path(args: argparse.Namespace) -> Path:
    if not args.locations:
        raise _usage("--locations CSV is required")
    locations = Path(args.locations)
    if not locations.is_file():
        raise CliError(
            f"no such locations file: {args.locations} (it must be a CSV with lat and lon columns)",
            code="no_such_file",
            status=EXIT_INPUT,
        )
    return locations


# ---------------------------------------------------------------------------
# writing
# ---------------------------------------------------------------------------


def _resolve_format(requested: str | None, output: str, default: str) -> str:
    if requested is not None:
        return requested
    if output == "-":
        return default
    suffix = Path(output).suffix.lower()
    if suffix in _EXTENSIONS:
        return _EXTENSIONS[suffix]
    raise _usage(
        f"cannot tell the output format of {output!r} from its extension; use --format"
    )


def _cell(value: Any) -> str:
    return "" if value is None else str(value)


def _aligned_text(table: pa.Table) -> str:
    """Columns padded to their widths, for reading in a terminal."""
    names = table.column_names
    columns = [
        [_cell(value) for value in table.column(index).to_pylist()]
        for index in range(table.num_columns)
    ]
    widths = [
        max([len(name), *(len(cell) for cell in column)])
        for name, column in zip(names, columns, strict=True)
    ]
    lines = [
        "  ".join(
            name.ljust(width) for name, width in zip(names, widths, strict=True)
        ).rstrip()
    ]
    for row in range(table.num_rows):
        cells = (
            column[row].ljust(width)
            for column, width in zip(columns, widths, strict=True)
        )
        lines.append("  ".join(cells).rstrip())
    return "\n".join(lines) + "\n"


def _json_value(value: Any) -> Any:
    # NaN and infinity are not JSON; a missing value is null.
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def _records(table: pa.Table) -> list[dict[str, Any]]:
    return [
        {key: _json_value(value) for key, value in row.items()}
        for row in table.to_pylist()
    ]


def _json_text(table: pa.Table) -> str:
    return json.dumps(_records(table), default=str) + "\n"


def _jsonl_text(table: pa.Table) -> str:
    return "".join(json.dumps(record, default=str) + "\n" for record in _records(table))


def _emit(data: bytes, output: str) -> None:
    if output != "-":
        Path(output).write_bytes(data)
        return
    sys.stdout.flush()
    buffer = getattr(sys.stdout, "buffer", None)
    if buffer is not None:
        buffer.write(data)
        buffer.flush()
    else:
        sys.stdout.write(data.decode())


def _write(table: pa.Table, output: str, fmt: str) -> None:
    if fmt in _BINARY_FORMATS and output == "-":
        raise _usage(
            f"{fmt} is binary: give a file name with -o instead of writing to stdout"
        )
    try:
        if fmt == "parquet":
            pa_parquet.write_table(table, output)
        elif fmt == "arrow":
            feather.write_feather(table, output)
        elif fmt == "csv":
            sink = pa.BufferOutputStream()
            pa_csv.write_csv(table, sink)
            _emit(sink.getvalue().to_pybytes(), output)
        elif fmt == "json":
            _emit(_json_text(table).encode(), output)
        elif fmt == "jsonl":
            _emit(_jsonl_text(table).encode(), output)
        else:
            _emit(_aligned_text(table).encode(), output)
    except BrokenPipeError:  # the reader went away, as with `... | head`
        raise
    except OSError as error:
        raise CliError(
            f"cannot write {output}: {error.strerror or error}", code="output_error"
        ) from error


# ---------------------------------------------------------------------------
# commands
# ---------------------------------------------------------------------------


def _cmd_info(args: argparse.Namespace) -> int:
    fmt = _resolve_format(args.format, args.output, "table")
    selection = parse_where(args.where)
    keys = list(dict.fromkeys(args.key or ()))
    for key in keys:
        if key in _INFO_FIELD_NAMES:
            raise _usage(
                f"--key {key} clashes with a column of info; choose another key"
            )
    tables = [_info_table(path, selection, keys) for path in args.inputs]
    table = pa.concat_tables(tables, promote_options="permissive")
    _check_match(table.num_rows, args)  # one row per field
    _write(_apply_limit(table, args.limit), args.output, fmt)
    return EXIT_OK


def _cmd_summary(args: argparse.Namespace) -> int:
    selection = parse_where(args.where)
    summaries = []
    for path in args.inputs:
        reader = _open(path, selection)
        summaries.append(dataclasses.replace(_read(path, reader.summary), source=path))
    _check_match(sum(s.n_messages for s in summaries), args)
    if args.format == "json":
        payload = [s.to_dict() for s in summaries]
        text = json.dumps(payload[0] if len(payload) == 1 else payload, indent=2)
    else:
        text = "\n\n".join(s.format() for s in summaries)
    _emit(f"{text}\n".encode(), "-")
    if args.fail_on_warning and any(s.warnings for s in summaries):
        return EXIT_WARNING
    return EXIT_OK


def _split_columns(text: str) -> list[str]:
    """The names of a comma separated --columns value (blanks around a name are ignored)."""
    names = [name.strip() for name in text.split(",")]
    if not all(names):
        raise ValueError("empty column name in the list")
    return names


def _check_view_columns(text: str, values: bool) -> None:
    """Validate --columns against the columns the view will have, without reading anything. Raises a usage error."""
    try:
        names = _split_columns(text)
        schema = _CONVERT_SCHEMA if values else _info_schema([])
        for name in names:
            if not values and name not in schema.names and name in _CONVERT_SCHEMA.names:
                raise ValueError(f"unknown column {name!r} (available with --values)")
        TableView(schema.empty_table()).select_columns(names)
    except ValueError as error:
        raise _usage(f"--columns: {error}") from error


def _cmd_view(args: argparse.Namespace) -> int:
    selection = parse_where(args.where)
    for path in args.inputs:
        _open(path, selection)  # a missing or unreadable input is reported before anything else
    if args.columns is not None:
        _check_view_columns(args.columns, args.values)  # before the Textual check: bad names are reported without it
    try:
        import textual  # noqa: F401
    except ImportError as error:
        raise CliError(
            "the terminal browser needs Textual: pip install 'gribtoarrow[tui]'",
            code="missing_extra",
            status=EXIT_ERROR,
        ) from error
    if args.values:
        tables = [
            _read(path, lambda: _open(path, selection).to_table())
            for path in args.inputs
        ]
        table = _combine(args.inputs, tables)
    else:
        table = pa.concat_tables(
            [_info_table(path, selection, []) for path in args.inputs],
            promote_options="permissive",
        )
    _check_match(table.num_rows, args)
    table = _apply_limit(table, args.limit)
    try:
        view = TableView(table, filter=args.filter)
    except FilterError as error:
        raise _usage(f"--filter: {error}") from error
    if args.columns is not None:
        try:
            view = view.select_columns(_split_columns(args.columns))
        except ValueError as error:
            raise _usage(f"--columns: {error}") from error
    from ._browse import browse

    browse(view)
    return EXIT_OK


def _fields_kept(paths: Sequence[str], selection: dict[str, Any]) -> int:
    """How many fields the selection keeps, over all inputs. Reads the headers only, no values."""
    return sum(
        _read(path, lambda: sum(1 for _ in _open(path, selection))) for path in paths
    )


def _cmd_convert(args: argparse.Namespace) -> int:
    fmt = _resolve_format(args.format, args.output, "csv")
    selection = parse_where(args.where)
    _check_match(_fields_kept(args.inputs, selection), args)
    h3_resolution = args.h3_resolution
    # only passed when asked for: other readers of the CLI (not every one has the conservative remapping) keep working
    options: dict[str, Any] = {"h3_method": args.h3_method} if args.h3_method != "point" else {}
    options.update(_variable_names(args))
    tables = [
        _read(
            path,
            lambda: _open(path, selection).to_table(h3_resolution=h3_resolution, **options),
            points=h3_resolution is not None,
        )
        for path in args.inputs
    ]
    table = _combine(args.inputs, tables)
    _write(_apply_limit(table, args.limit), args.output, fmt)
    return EXIT_OK


def _cmd_points(args: argparse.Namespace) -> int:
    fmt = _resolve_format(args.format, args.output, "csv")
    selection = parse_where(args.where)
    _locations_path(args)
    _check_match(_fields_kept(args.inputs, selection), args)
    tables = [
        _read(
            path,
            lambda: _points_reader(path, selection, args).to_table(**_variable_names(args)),
            points=True,
        )
        for path in args.inputs
    ]
    table = _combine(args.inputs, tables)
    _write(_apply_limit(table, args.limit), args.output, fmt)
    return EXIT_OK


def _cmd_mean(args: argparse.Namespace) -> int:
    fmt = _resolve_format(args.format, args.output, "csv")
    selection = parse_where(args.where)
    if (args.locations is None) == (args.shapes is None):
        raise _usage("give one of --locations CSV and --shapes FILE")
    if args.locations:
        _locations_path(args)
        if args.weight is None and args.statistic == "mean":
            raise _usage("--weight COLUMN is required with --locations")
    elif not Path(args.shapes).is_file():
        raise CliError(f"no such file: {args.shapes} (--shapes)", code="no_such_file", status=EXIT_INPUT)
    elif args.weight is not None or args.statistic != "mean":
        raise _usage("--weight and --statistic sum are for --locations: shapes are weighted by area")
    _check_match(_fields_kept(args.inputs, selection), args)
    by = None if args.by is None else _split_columns(args.by)

    def read(path: str) -> pa.Table:
        if args.locations:
            reader = _points_reader(path, selection, args)
        else:
            reader = _open(path, selection).with_shapes(
                args.shapes, label=args.label, properties=True, cells=args.cells
            )
        if next(iter(reader), None) is None:  # --where matched nothing in this file, which was noted
            return pa.table({})
        return gribtoarrow.weighted_mean(reader, by=by, weight=args.weight, statistic=args.statistic)

    tables = [_read(path, lambda: read(path), points=True) for path in args.inputs]
    table = _combine(args.inputs, tables)
    _write(_apply_limit(table, args.limit), args.output, fmt)
    return EXIT_OK


def _cmd_heights(args: argparse.Namespace) -> int:
    from ._heights import NOTICE, fill_heights
    from ._reader import _read_csv

    fmt = _resolve_format(args.format, args.output, "csv")
    path = _locations_path(args)

    def note(message: str) -> None:
        print(f"gribtoarrow: {message}", file=sys.stderr)

    table = _read(str(path), lambda: _read_csv(path))
    try:
        filled, rows = fill_heights(
            table, args.column, map_dir=args.map_dir, offline=args.offline, report=note
        )
    except FileNotFoundError as error:
        raise CliError(str(error), code="no_such_file", status=EXIT_INPUT) from error
    except ValueError as error:
        raise CliError(f"{path}: {error}", code="bad_locations", status=EXIT_INPUT) from error
    except gribtoarrow.RangeRequestError as error:
        raise CliError(str(error), code="download_failed") from error
    if fmt == "csv":
        # the text of the other columns as it is: a station "00123" must not become 123
        _emit(_csv_with(path, args.column, filled[args.column].to_pylist(), set(rows)), args.output)
    else:
        _write(filled, args.output, fmt)
    if rows:
        note(f"looked up {len(rows)} height(s) in the Copernicus DEM. If you pass them on, its licence asks for: {NOTICE}")
    return EXIT_OK


def _csv_with(path: Path, column: str, heights: Sequence[float], filled: set[int]) -> bytes:
    """The CSV file with the heights of the rows ``filled``."""
    with open(path, newline="", encoding="utf-8-sig") as f:
        header, *rows = [row for row in csv.reader(f) if row]
    if len(rows) != len(heights):  # never put a height on another row
        raise CliError(f"{path}: {len(rows)} rows as text but {len(heights)} as a table", code="bad_locations", status=EXIT_INPUT)
    if column not in header:
        header.append(column)
        rows = [[*row, ""] for row in rows]
    at = header.index(column)
    for i in filled:
        rows[i][at] = repr(heights[i])
    text = io.StringIO()
    csv.writer(text, lineterminator="\n").writerows([header, *rows])
    return text.getvalue().encode()


def _schema_table(schema: pa.Schema) -> pa.Table:
    """A table with one row per column of ``schema``: its name and type."""
    return pa.Table.from_pylist(
        [{"column": field.name, "type": str(field.type)} for field in schema],
        schema=pa.schema([("column", pa.string()), ("type", pa.string())]),
    )


def _points_schema(
    path: str, selection: dict[str, Any], args: argparse.Namespace
) -> pa.Schema | None:
    """The columns `points` writes for this input, read from its first matching field (its values are decoded)."""
    field = next(iter(_points_reader(path, selection, args)), None)
    if field is None:
        return None
    # the same columns, in the same order, as the to_table() of a points reader
    return pa.schema(
        [
            pa.field("file", pa.string()),
            *_POINT_ID_FIELDS,
            *field.get_data_with_locations().schema,
        ]
    )


def _cmd_describe(args: argparse.Namespace) -> int:
    fmt = _resolve_format(args.format, args.output, "table")
    if args.what in ("info", "convert"):
        if args.inputs or args.where:
            raise _usage(
                f"describe {args.what} takes no FILE or --where: its columns are fixed"
            )
        schema = _info_schema([]) if args.what == "info" else _CONVERT_SCHEMA
    else:
        if not args.inputs:
            raise _usage(
                "describe points needs a FILE, to find the columns of its values"
            )
        _locations_path(args)
        selection = parse_where(args.where)
        schema = _read(
            args.inputs[0],
            lambda: _points_schema(args.inputs[0], selection, args),
            points=True,
        )
        if schema is None:
            if args.strict:
                raise CliError(
                    "--where matched no fields, so there are no columns to describe",
                    code="no_match",
                    status=EXIT_NO_MATCH,
                )
            raise CliError(
                "--where matched no fields, so there are no columns to describe"
            )
    _write(_schema_table(schema), args.output, fmt)
    return EXIT_OK


# ---------------------------------------------------------------------------
# argument parsing
# ---------------------------------------------------------------------------


def _positive_int(text: str) -> int:
    value = int(text)
    if value < 0:
        raise argparse.ArgumentTypeError("must be 0 or more")
    return value


def _h3_resolution(text: str) -> int | str:
    if text == "auto":
        return text
    try:
        value = int(text)
    except ValueError:
        value = -1
    if not 0 <= value <= 15:
        raise argparse.ArgumentTypeError("must be an integer from 0 to 15, or 'auto'")
    return value


def _add_inputs(parser: argparse.ArgumentParser, required: bool = True) -> None:
    parser.add_argument(
        "inputs",
        nargs="+" if required else "*",
        metavar="FILE",
        help="GRIB or Zarr input: a path or an https:// URL",
    )


def _add_where(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--where",
        action="append",
        metavar="KEY=VALUE[,VALUE...]",
        help="keep only matching fields; repeat for other keys. KEY is a field attribute (variable, level, level_type, "
        "step, member, valid_time, reference_time) or any eccodes key, e.g. --where paramId=130,167",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help=f"exit {EXIT_NO_MATCH} when --where matches nothing (otherwise a warning is printed)",
    )


def _add_output(parser: argparse.ArgumentParser, default_output: str) -> None:
    parser.add_argument(
        "-o",
        "--output",
        default="-",
        metavar="FILE",
        help=f"file to write (the format follows its extension); - writes to stdout (default: {default_output})",
    )
    parser.add_argument(
        "-f",
        "--format",
        choices=_FORMATS,
        help="output format, overriding the extension of --output",
    )


def _add_limit(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--limit",
        type=_positive_int,
        metavar="N",
        help="write at most N rows (0 writes only the header); a note on stderr says how many were left out. "
        "The input is still decoded in full, so this limits the output, not the time taken",
    )


def _add_variable_names(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--variable-names",
        choices=("off", "eccodes", "noaa", "canonical"),
        default=None,
        help="add the columns variable (its name in this convention, e.g. total_precipitation for canonical and APCP for "
        "noaa) and units; no value is converted",
    )


def _variable_names(args: argparse.Namespace) -> dict[str, Any]:
    """The option as an argument of `to_table`, only if it was given."""
    return {} if args.variable_names is None else {"variable_names": args.variable_names}


def _add_points_options(
    parser: argparse.ArgumentParser, locations_required: bool
) -> None:
    parser.add_argument(
        "--locations",
        required=locations_required,
        metavar="CSV",
        help="CSV with lat and lon columns",
    )
    parser.add_argument(
        "--nearest",
        choices=("cell", "valid"),
        default="cell",
        help="cell: the nearest grid point (default); valid: the nearest grid point that has a value",
    )
    parser.add_argument(
        "--max-distance",
        type=float,
        metavar="KM",
        help="ignore grid points farther than this (75 km with --nearest valid)",
    )
    parser.add_argument(
        "--neighbours",
        type=int,
        default=1,
        metavar="K",
        help="the K nearest grid points, one row each (default 1)",
    )
    parser.add_argument(
        "--interpolate",
        choices=("idw", "bilinear"),
        help="one row per location: idw: inverse distance weighted mean of its neighbours (needs --neighbours 2 or "
        "more); bilinear: between the corners of its grid cell (lat / lon and Gaussian grids)",
    )
    parser.add_argument(
        "--local-time",
        action="store_true",
        help="add timezone and local_datetime columns (needs gribtoarrow[timezones])",
    )
    parser.add_argument(
        "--height",
        metavar="COLUMN",
        help="correct the 2 m temperature for the height of the locations, which this column of the CSV has in metres "
        "(the heights command adds it); adds uncorrected_value and height_difference columns",
    )
    parser.add_argument(
        "--model-height",
        metavar="FILE",
        help="a file with the height of the model's ground, orog or z at the surface (default: the input itself)",
    )
    parser.add_argument(
        "--lapse-rate",
        type=float,
        default=6.5,
        metavar="C_PER_KM",
        help="how much colder the air is for each km higher up (default: %(default)s)",
    )


_EPILOG = f"""exit status:
  0  success (a --where that matches nothing is a warning, unless --strict)
  1  any other error, such as an output file that can't be written
  2  bad usage: an unknown option, a malformed --where, an unknown output format
  3  an input that is missing or can't be read as GRIB or Zarr
  {EXIT_NO_MATCH}  --where matched nothing, with --strict
  {EXIT_WARNING}  summary --fail-on-warning found a warning
"""


_error_format = (
    "text"  # set by main() before parsing, so argparse errors follow --error-format too
)


class _ArgumentParser(argparse.ArgumentParser):
    """argparse reports usage errors itself; with --error-format json they are reported as JSON instead."""

    def error(self, message: str) -> NoReturn:
        if _error_format == "json":
            _report("usage", message, "json")
            raise SystemExit(EXIT_USAGE)
        super().error(message)


def _error_format_in(argv: Sequence[str]) -> str:
    for index, item in enumerate(argv):
        if item == "--error-format" and index + 1 < len(argv):
            return argv[index + 1]
        if item.startswith("--error-format="):
            return item.partition("=")[2]
    return "text"


def build_parser() -> argparse.ArgumentParser:
    parser = _ArgumentParser(
        prog="gribtoarrow",
        description="Read GRIB files and write their values as tables: CSV, JSON, JSON lines, Parquet or Arrow IPC.",
        epilog=_EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--version", action="version", version=f"%(prog)s {gribtoarrow.__version__}"
    )
    parser.add_argument(
        "--error-format",
        choices=("text", "json"),
        default="text",
        help="how errors are written to stderr: text, or a JSON object with a code and a message "
        "(give this before the command)",
    )
    commands = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")

    info = commands.add_parser(
        "info",
        help="list the fields of GRIB files, one row each",
        description="One row per field, without decoding values.",
    )
    _add_inputs(info)
    _add_where(info)
    _add_output(info, default_output="a table on stdout")
    _add_limit(info)
    info.add_argument(
        "--key",
        action="append",
        metavar="KEY",
        help="add a column with the value of an eccodes key (repeatable), e.g. --key paramId --key gridType",
    )
    info.set_defaults(handler=_cmd_info)

    summary = commands.add_parser(
        "summary",
        help="summarise the contents of GRIB files: parameters, levels, times, grids and warnings",
        description="Reads the headers only (no values) and reports what the files hold and what looks odd.",
    )
    _add_inputs(summary)
    _add_where(summary)
    summary.add_argument(
        "-f",
        "--format",
        choices=("text", "json"),
        default="text",
        help="text report (default) or JSON (one object, a list for several files)",
    )
    summary.add_argument(
        "--fail-on-warning",
        action="store_true",
        help=f"exit {EXIT_WARNING} when the summary has a warning (a note does not count)",
    )
    summary.set_defaults(handler=_cmd_summary)

    view = commands.add_parser(
        "view",
        help="browse the fields (or the decoded values) of GRIB files in an interactive terminal table",
        description="Opens a terminal browser: scroll, filter with / and sort with s / S. By default one row per "
        "field (headers only, like info); --values browses the decoded values. Needs pip install 'gribtoarrow[tui]'.",
    )
    _add_inputs(view)
    _add_where(view)
    _add_limit(view)
    view.add_argument(
        "--values",
        action="store_true",
        help="browse the decoded values (one row per grid point, like convert) instead of one row per field",
    )
    view.add_argument(
        "--filter",
        metavar="EXPR",
        help="the filter to start with, e.g. --filter 'level > 500 and variable == \"t\"'",
    )
    view.add_argument(
        "--columns",
        metavar="a,b,c",
        help="the columns to show at the start, in this order (comma separated); press c in the browser to change them. "
        "The default view has one row per message with the columns file, field, variable, level_type, level, step, "
        "start_step, step_type, valid_time, reference_time, member, units and grid_id. The decoded columns (shortName, "
        "typeOfLevel, Latitudes, Longitudes, Values, ...) need --values",
    )
    view.set_defaults(handler=_cmd_view)

    convert = commands.add_parser(
        "convert",
        help="write the decoded values of the fields",
        description="Every grid point of every field, one row each.",
    )
    _add_inputs(convert)
    _add_where(convert)
    _add_output(convert, default_output="CSV on stdout")
    _add_limit(convert)
    convert.add_argument(
        "--h3-resolution",
        type=_h3_resolution,
        default=None,
        metavar="N",
        help="add a column h3 (uint64) with the H3 hexagon of every row at resolution N (0 to 15), "
        "or 'auto' to pick one per grid",
    )
    convert.add_argument(
        "--h3-method",
        choices=("point", "conservative"),
        default="point",
        help="with --h3-resolution: 'point' (default) indexes every grid point; 'conservative' writes one row per "
        "hexagon with the area-weighted mean of the grid cells overlapping it and a coverage column",
    )
    _add_variable_names(convert)
    convert.set_defaults(handler=_cmd_convert)

    points = commands.add_parser(
        "points",
        help="write the values at a list of locations",
        description="Values at the locations of a CSV file (columns lat and lon; other columns are kept).",
    )
    _add_inputs(points)
    _add_where(points)
    _add_output(points, default_output="CSV on stdout")
    _add_limit(points)
    _add_points_options(points, locations_required=True)
    _add_variable_names(points)
    points.set_defaults(handler=_cmd_points)

    mean = commands.add_parser(
        "mean",
        help="write one value for each zone: the weighted mean over locations, or the area mean of shapes",
        description="The mean of each field over the locations of a CSV file, weighted by one of its columns, or over the "
        "grid points in shapes, weighted by area. The column coverage is the share of the weight which had a value.",
    )
    _add_inputs(mean)
    _add_where(mean)
    _add_output(mean, default_output="CSV on stdout")
    _add_limit(mean)
    mean.add_argument(
        "--by",
        metavar="COLUMN[,COLUMN...]",
        help="a mean for each value of these columns of the locations or properties of the shapes (default: one of all "
        "the locations, one of each shape)",
    )
    mean.add_argument("--weight", metavar="COLUMN", help="the column with the weight of each location")
    mean.add_argument(
        "--statistic",
        choices=("mean", "sum"),
        default="mean",
        help="sum: add up value * weight (the values, without --weight) of the locations",
    )
    mean.add_argument("--shapes", metavar="FILE", help="GeoJSON or shapefile, instead of --locations")
    mean.add_argument("--label", metavar="PROPERTY", help="the property with the name of each shape")
    mean.add_argument(
        "--cells",
        choices=("centre", "touched", "fraction"),
        default="centre",
        help="which grid cells are in a shape: with their centre in it (default), any they touch, or by the part inside",
    )
    _add_points_options(mean, locations_required=False)
    mean.set_defaults(handler=_cmd_mean)

    heights = commands.add_parser(
        "heights",
        help="add the height of the ground to a CSV file of locations",
        description="Adds a column with the height of each location, in metres, from a free map of the world (Copernicus "
        "DEM GLO-90). The files of the map which are needed, a few MB for each degree of latitude and longitude, are "
        "downloaded once and kept. Heights which the file has already are kept. Needs gribtoarrow[geotiff].",
    )
    heights.add_argument("locations", metavar="CSV", help="a CSV file with lat and lon columns; other columns are kept")
    _add_output(heights, default_output="CSV on stdout")
    heights.add_argument(
        "--column", default="elevation", metavar="NAME", help="the column of the heights (default: %(default)s)"
    )
    heights.add_argument(
        "--map-dir",
        metavar="DIR",
        help="where the files of the map are kept, or are already (default: in the user's cache directory)",
    )
    heights.add_argument("--offline", action="store_true", help="download nothing: fail if a file of the map is missing")
    heights.set_defaults(handler=_cmd_heights)

    describe = commands.add_parser(
        "describe",
        help="print the columns (name and type) of a command's output, without the rows",
        description="For info and convert the columns are fixed. For points they depend on the options, so give a FILE "
        "and the same options; the first field is read to find them.",
    )
    describe.add_argument(
        "what", choices=("info", "convert", "points"), metavar="COMMAND"
    )
    _add_inputs(describe, required=False)
    _add_where(describe)
    _add_output(describe, default_output="a table on stdout")
    _add_points_options(describe, locations_required=False)
    describe.set_defaults(handler=_cmd_describe)
    return parser


def _report(code: str, message: str, error_format: str) -> None:
    if error_format == "json":
        print(
            json.dumps({"error": {"code": code, "message": message}}), file=sys.stderr
        )
    else:
        print(f"gribtoarrow: error: {message}", file=sys.stderr)


def main(argv: Sequence[str] | None = None) -> int:
    global _error_format
    raw = list(sys.argv[1:] if argv is None else argv)
    _error_format = _error_format_in(raw)
    args = build_parser().parse_args(raw)
    try:
        return args.handler(args)
    except (
        BrokenPipeError
    ):  # the reader went away, as with `gribtoarrow convert ... | head`
        return EXIT_OK
    except CliError as error:
        _report(error.code, str(error), args.error_format)
        return error.status
    except Exception as error:  # one line with the exception type, not a traceback
        _report("error", f"{type(error).__name__}: {error}", args.error_format)
        return EXIT_ERROR
