"""What a `TableReader` pipeline needs from the columns of its table.

A table needs only the columns the pipeline uses, which is known from what the user asked of the reader at run time (the
configuring calls it recorded, the ``where`` conditions, the terminal call), not from their source code. This module is
the declarative part: the *roles* a column can play with the names each is looked for under, and one entry per
operation giving the roles it needs. A later operation (derived fields, wind ...) adds an entry to `REQUIREMENTS`.

=====================================  ========================================================================
operation                              roles needed (besides latitude and longitude, which every read needs)
=====================================  ========================================================================
reading the table (every read)         latitude, longitude
``with_locations``                     nothing; ``local_time=True``: valid_time; ``nearest="valid"`` and
                                       ``interpolate="idw"``: value
``with_shapes``                        nothing
``where(k=...)``                       the role of ``k`` (``variable``, ``level``, ... or any column by name)
``to_parquet(partition_by=[...])``     the role (or column) of each key
``field_by=[...]``                     those columns
``keep=[...]``                         those columns
``variables={...}`` (wide table)       the mapped columns (numeric); they take the place of the value column
=====================================  ========================================================================

This module must not import ``_table`` or ``_reader``.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any, NamedTuple

from . import _names as colnames

__all__ = ["REQUIREMENTS", "ROLES", "Need", "TableCheck", "needs_for", "role_of"]

#: the identifying columns by role, each with the names it is looked for under (the names of `to_table`, then v1 style)
IDENTITY: dict[str, tuple[str, ...]] = {
    "message_id": ("message_id",),
    "variable": ("shortName", "variable"),
    "parameter_id": ("parameterId", "parameter_id"),
    "level_type": ("typeOfLevel", "level_type"),
    "level": ("level",),
    "step": ("step",),
    "start_step": ("startStep", "start_step"),
    "valid_time": ("datetime", "valid_time"),
    "reference_time": ("forecast_date", "reference_time"),
    "member": ("modelNo", "member"),
}

#: every role with the column names it is looked for under, in order
ROLES: dict[str, tuple[str, ...]] = {
    "latitude": tuple(lat for lat, _ in colnames.GRID_COORDINATES),
    "longitude": tuple(lon for _, lon in colnames.GRID_COORDINATES),
    "value": colnames.VALUE_COLUMNS,
    **IDENTITY,
    # no column of the table: only the mapping of a wide table (``variables=``) can give it
    "units": (),
}

_LABELS = {
    "latitude": "a grid coordinate column (latitude)",
    "longitude": "a grid coordinate column (longitude)",
    "variable": "a variable (short name) column",
    "parameter_id": "a parameter id column",
    "level_type": "a level type column",
    "valid_time": "a valid time column",
    "reference_time": "a reference time column",
    "start_step": "a start step column",
    "message_id": "a message id column",
}


def role_label(role: str) -> str:
    return _LABELS.get(role) or f"a {role.replace('_', ' ')} column"


def role_of(name: str) -> str | None:
    """The role a column name stands for (``"shortName"`` and ``"variable"`` are the role ``variable``), None for any
    other name."""
    if name in ROLES:
        return name
    for role, aliases in ROLES.items():
        if name in aliases:
            return role
    return None


class Need(NamedTuple):
    """One requirement: ``operation`` needs the ``role`` (or, if ``role`` is None, the column called ``column``)."""

    operation: str
    role: str | None
    column: str | None = None

    @property
    def accepted(self) -> tuple[str, ...]:
        """The column names which satisfy it."""
        return ROLES[self.role] if self.role is not None else (self.column or "",)

    @property
    def label(self) -> str:
        return role_label(self.role) if self.role is not None else f"the column {self.column!r}"


def column_need(operation: str, name: str) -> Need:
    """The need for the column ``name``: a role if the name is one of the identifying columns, else that column."""
    role = role_of(name)
    return Need(operation, role) if role is not None else Need(operation, None, name)


def _reading(arguments: Mapping[str, Any]) -> list[Need]:
    return [Need("reading the grid", "latitude"), Need("reading the grid", "longitude")]


def _with_locations(arguments: Mapping[str, Any]) -> list[Need]:
    needs: list[Need] = []
    if arguments.get("local_time"):
        needs.append(Need("with_locations(local_time=True)", "valid_time"))
    if arguments.get("nearest") == "valid":
        needs.append(Need("with_locations(nearest='valid')", "value"))
    if arguments.get("height") is not None:
        needs.append(Need("with_locations(height=...)", "value"))
    interpolate = arguments.get("interpolate")
    if interpolate is not None:
        needs.append(Need(f"with_locations(interpolate={interpolate!r})", "value"))
    return needs


def _with_shapes(arguments: Mapping[str, Any]) -> list[Need]:
    return []


def _where(arguments: Mapping[str, Any]) -> list[Need]:
    selection = arguments.get("selection") or {}
    # step_type is a property of a GRIB field the table does not have: it is always None, as before
    return [column_need(f"where({key}=...)", key) for key in selection if key != "step_type"]


def _to_parquet(arguments: Mapping[str, Any]) -> list[Need]:
    keys = arguments.get("partition_by") or ()
    if isinstance(keys, str):
        keys = [keys]
    return [column_need(f"to_parquet(partition_by=[{key!r}])", key) for key in keys]


def _field_by(arguments: Mapping[str, Any]) -> list[Need]:
    return [Need(f"field_by=[{key!r}]", None, key) for key in arguments.get("field_by") or ()]


def _keep(arguments: Mapping[str, Any]) -> list[Need]:
    return [Need(f"keep=[{key!r}]", None, key) for key in arguments.get("keep") or ()]


def _variables(arguments: Mapping[str, Any]) -> list[Need]:
    return [Need(f"variables=[{key!r}]", None, key) for key in arguments.get("variables") or ()]


#: operation -> the function giving its needs from the arguments of the call
REQUIREMENTS: dict[str, Callable[[Mapping[str, Any]], list[Need]]] = {
    "reading": _reading,
    "with_locations": _with_locations,
    "with_shapes": _with_shapes,
    "where": _where,
    "to_parquet": _to_parquet,
    "field_by": _field_by,
    "keep": _keep,
    "variables": _variables,
}


def needs_for(operation: str, arguments: Mapping[str, Any]) -> list[Need]:
    """The needs of one call of ``operation`` (an empty list for an operation with no entry)."""
    function = REQUIREMENTS.get(operation)
    return [] if function is None else function(arguments)


class CheckRow(NamedTuple):
    """One line of a `TableCheck`: ``operation`` needs the ``role`` and the table has it as ``found`` (a column name, a
    ``variables=`` mapping, or None if it is missing)."""

    operation: str
    role: str
    accepted: tuple[str, ...]
    found: str | None


class TableCheck:
    """
    The columns the pipeline of a `TableReader` needs, and whether the table has them: the result of
    `TableReader.check`. Nothing of the table's data was read.

    Attributes
    ----------
    rows : tuple of CheckRow
        Every (operation, role needed) with the column which satisfies it, or None.
    columns : tuple of str
        The columns of the table.
    ok : bool
        Nothing is missing.
    missing : tuple of CheckRow
        The rows without a column.
    """

    __slots__ = ("rows", "columns")

    def __init__(self, rows: Iterable[CheckRow], columns: Sequence[str]) -> None:
        self.rows: tuple[CheckRow, ...] = tuple(dict.fromkeys(rows))
        self.columns: tuple[str, ...] = tuple(columns)

    @property
    def missing(self) -> tuple[CheckRow, ...]:
        return tuple(r for r in self.rows if r.found is None)

    @property
    def ok(self) -> bool:
        return not self.missing

    def message(self) -> str:
        """The error `raise_if_missing` raises: every missing role at once."""
        parts = []
        for row in self.missing:
            names = ", ".join(row.accepted) if row.accepted else "only the variables= mapping gives it"
            parts.append(f"{row.operation} needs {_label_of(row)} (one of: {names})")
        return f"The table lacks columns the pipeline needs: {'; '.join(parts)}. The table has: {list(self.columns)}"

    def raise_if_missing(self) -> None:
        if not self.ok:
            raise ValueError(self.message())

    def __bool__(self) -> bool:
        return self.ok

    def __repr__(self) -> str:
        lines = [f"<TableCheck {'ok' if self.ok else f'{len(self.missing)} missing'}>"]
        for row in self.rows:
            found = f"-> {row.found}" if row.found is not None else "-> MISSING"
            lines.append(f"  {row.operation}: {row.role} {found}")
        lines.append(f"  the table has: {list(self.columns)}")
        return "\n".join(lines)


def _label_of(row: CheckRow) -> str:
    # a role gets its label; a raw column (role == the column name) is shown by its name
    return role_label(row.role) if row.role in ROLES else f"the column {row.role!r}"
