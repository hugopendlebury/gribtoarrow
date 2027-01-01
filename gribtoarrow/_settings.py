"""User settable defaults and overrides: ``longitudes``, ``names``, ``missing``, ``variable_names``,
``max_workers`` and ``prefetch``.

Where the value of a setting comes from, highest precedence first:

1. the argument of the call (``reader.to_table(longitudes="file")``);
2. the reader's own setting (``GribReader(path, longitudes="file")``), kept by everything the reader makes;
3. an enclosing ``with gribtoarrow.settings(...)`` block (a `contextvars.ContextVar`: per thread and per asyncio task);
4. the process wide defaults, `set_defaults` (and `set_longitudes` / `set_column_names`);
5. the environment, read once at import (``GRIBTOARROW_LONGITUDES``, ``GRIBTOARROW_NAMES``,
   ``GRIBTOARROW_MISSING``, ``GRIBTOARROW_VARIABLE_NAMES``, ``GRIBTOARROW_MAX_WORKERS``, ``GRIBTOARROW_PREFETCH``);
6. the library default.

This module imports nothing from the package, so every other module may import it.
"""

from __future__ import annotations

import contextvars
import os
import threading
from collections.abc import Callable, Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Literal

__all__ = ["Setting", "get_defaults", "set_defaults", "settings"]

Source = Literal["settings", "set_defaults", "env", "default"]


@dataclass(frozen=True)
class Setting:
    """The effective value of a setting and the layer it comes from: ``"settings"`` (a ``with settings(...)``
    block), ``"set_defaults"``, ``"env"`` (the environment variable) or ``"default"``."""

    value: Any
    source: Source


def _choice(name: str, message: str, *choices: str) -> Callable[[object], Any]:
    def check(value: object) -> Any:
        if value not in choices:
            raise ValueError(f"{name} must be {message}, not {value!r}")
        return value

    return check


def _count(name: str) -> Callable[[object], Any]:
    def check(value: object) -> Any:
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"{name} must be an integer of at least 1, not {value!r}")
        if value < 1:
            raise ValueError(f"{name} must be at least 1")
        return value

    return check


def _missing_check(value: object) -> Any:
    if isinstance(value, str):
        if value not in ("null", "file"):
            raise ValueError(f"missing must be 'null', 'file' or a number, not {value!r}")
        return value
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"missing must be 'null', 'file' or a number, not {value!r}")
    if value != value or value in (float("inf"), float("-inf")):
        raise ValueError(f"missing must be 'null', 'file' or a finite number, not {value!r}: use 'null' for no value")
    return value


def _variable_names_check(value: object) -> Any:
    if isinstance(value, str) and value in ("off", "eccodes", "noaa", "canonical"):
        return value
    if not isinstance(value, Mapping):
        raise ValueError(
            f"variable_names must be 'off', 'eccodes', 'noaa', 'canonical' or a mapping of paramId / shortName to name, "
            f"not {value!r}"
        )
    for key, name in value.items():
        if isinstance(key, bool) or not isinstance(key, (int, str)):
            raise ValueError(f"the keys of variable_names must be a paramId (int) or a shortName (str), not {key!r}")
        if not isinstance(name, str) or not name:
            raise ValueError(f"the names of variable_names must be non-empty strings, not {name!r} (for {key!r})")
    return dict(value)  # a copy: changing the caller's mapping later changes nothing


def _parse_missing(text: str) -> object:
    if text in ("null", "file"):
        return text
    try:
        return int(text)
    except ValueError:
        pass
    try:
        return float(text)
    except ValueError:
        return text  # the validator reports it


@dataclass(frozen=True)
class _Spec:
    check: Callable[[object], Any]
    default: Any
    env: str
    parse_env: Callable[[str], object]


def _parse_int(text: str) -> object:
    try:
        return int(text)
    except ValueError:
        return text  # the validator reports it


_SPECS: dict[str, _Spec] = {
    "longitudes": _Spec(
        _choice(
            "longitudes", "'normalised', 'file' or 'both'", "normalised", "file", "both"
        ),
        "normalised",
        "GRIBTOARROW_LONGITUDES",
        str,
    ),
    "names": _Spec(
        _choice("names", "'v1' or 'legacy'", "legacy", "v1"),
        "legacy",
        "GRIBTOARROW_NAMES",
        str,
    ),
    "missing": _Spec(_missing_check, "null", "GRIBTOARROW_MISSING", _parse_missing),
    "variable_names": _Spec(_variable_names_check, "off", "GRIBTOARROW_VARIABLE_NAMES", str),
    "max_workers": _Spec(
        _count("max_workers"), None, "GRIBTOARROW_MAX_WORKERS", _parse_int
    ),
    "prefetch": _Spec(_count("prefetch"), None, "GRIBTOARROW_PREFETCH", _parse_int),
}

_lock = threading.Lock()
_process: dict[str, Any] = {}
_env: dict[str, Any] = {}
_overlay: contextvars.ContextVar[Mapping[str, Any]] = contextvars.ContextVar(
    "gribtoarrow_settings", default={}
)


def _load_env(environ: Mapping[str, str]) -> dict[str, Any]:
    values: dict[str, Any] = {}
    for name, spec in _SPECS.items():
        text = environ.get(spec.env, "")
        if text == "":
            continue
        try:
            value = spec.check(spec.parse_env(text.strip()))
        except ValueError as error:
            raise ValueError(
                f"invalid environment variable {spec.env}={text!r}: {error}"
            ) from None
        if value is not None:
            values[name] = value
    return values


_env.update(_load_env(os.environ))


def validate(name: str, value: object) -> Any:
    """``value`` if it is valid for the setting ``name``, else ValueError."""
    return _SPECS[name].check(value)


def _check_names(kwargs: Mapping[str, Any]) -> dict[str, Any]:
    unknown = sorted(set(kwargs) - set(_SPECS))
    if unknown:
        raise TypeError(
            f"unknown setting {unknown[0]!r}: the settings are {', '.join(_SPECS)}"
        )
    return {name: _SPECS[name].check(value) for name, value in kwargs.items()}


def set_defaults(
    *,
    longitudes: Any = None,
    names: Any = None,
    missing: Any = None,
    variable_names: Any = None,
    max_workers: int | None = None,
    prefetch: int | None = None,
) -> None:
    """
    Sets the process wide defaults of the given settings (``None``, or leaving one out, changes nothing for it).

    Parameters
    ----------
    longitudes : {"normalised", "file", "both"}, optional
        See `gribtoarrow.set_longitudes`.
    names : {"legacy", "v1"}, optional
        See `gribtoarrow.set_column_names`.
    missing : {"null", "file"} or float, optional
        What a point missing under a GRIB bitmap holds in the table outputs: null (``"null"``, the default), the
        field's own missing value marker (``"file"``: GRIB ``missingValue``; Zarr ``_FillValue`` / ``missing_value``,
        else null) or a number (the ``missing`` setting).
    variable_names : {"off", "eccodes", "noaa", "canonical"} or mapping, optional
        Whether `to_table` and `to_parquet` add a ``variable`` column with the name of the variable in this convention,
        and a ``units`` column (see `GribReader.to_table`). ``"off"``, the default, adds neither.
    max_workers : int, optional
        Threads of `map`, `to_table` and `to_parquet` (at least 1). By default the number of CPUs, at most 32.
    prefetch : int, optional
        Messages `map` keeps in flight (at least 1). By default ``2 * max_workers``.

    Notes
    -----
    A reader's setting, a ``with gribtoarrow.settings(...)`` block and the argument of a call all take precedence.
    """
    new = _check_names(
        {
            k: v
            for k, v in dict(
                longitudes=longitudes,
                names=names,
                missing=missing,
                variable_names=variable_names,
                max_workers=max_workers,
                prefetch=prefetch,
            ).items()
            if v is not None
        }
    )
    with _lock:
        _process.update(new)


def reset_defaults(*names: str) -> None:
    """Removes the `set_defaults` of the given settings (all of them if none is given): the environment and the
    library defaults apply again."""
    unknown = sorted(set(names) - set(_SPECS))
    if unknown:
        raise TypeError(f"unknown setting {unknown[0]!r}: the settings are {', '.join(_SPECS)}")
    with _lock:
        for name in names or tuple(_SPECS):
            _process.pop(name, None)


@contextmanager
def settings(
    *,
    longitudes: Any = None,
    names: Any = None,
    missing: Any = None,
    variable_names: Any = None,
    max_workers: int | None = None,
    prefetch: int | None = None,
) -> Generator[None]:
    """
    Overrides the given settings (see `set_defaults`) inside a ``with`` block, for the current thread or asyncio
    task only; threads started by `map` inside the block see them too. Blocks nest; the outer values are restored on
    exit. A reader's own setting and the arguments of a call still take precedence.

    Examples
    --------
    >>> with gribtoarrow.settings(longitudes="file", names="v1"):  # doctest: +SKIP
    ...     table = reader.to_table()
    """
    new = _check_names(
        {
            k: v
            for k, v in dict(
                longitudes=longitudes,
                names=names,
                missing=missing,
                variable_names=variable_names,
                max_workers=max_workers,
                prefetch=prefetch,
            ).items()
            if v is not None
        }
    )
    token = _overlay.set({**_overlay.get(), **new})
    try:
        yield
    finally:
        _overlay.reset(token)


def _lookup(name: str) -> Setting:
    overlay = _overlay.get()
    if name in overlay:
        return Setting(overlay[name], "settings")
    with _lock:
        if name in _process:
            return Setting(_process[name], "set_defaults")
    if name in _env:
        return Setting(_env[name], "env")
    return Setting(_SPECS[name].default, "default")


def get_defaults() -> dict[str, Setting]:
    """The effective value of every setting here and now (as a call without a reader would see it) and where it
    comes from: ``{"longitudes": Setting(value="normalised", source="default"), ...}``. ``max_workers`` and
    ``prefetch`` are ``None`` when automatic."""
    return {name: _lookup(name) for name in _SPECS}


def get(name: str) -> Any:
    """The effective value of the setting ``name`` outside any reader."""
    return _lookup(name).value


def resolve(name: str, call_value: object = None, reader: Any = None) -> Any:
    """The value of a setting for a call: its argument, else the setting of ``reader`` (any object with a
    ``_settings`` mapping, or None), else the with block / process / environment / library default."""
    if call_value is not None:
        return _SPECS[name].check(call_value)
    if reader is not None:
        own = getattr(reader, "_own_settings", None)
        if own and own.get(name) is not None:
            return own[name]
    return _lookup(name).value


def reader_settings(
    longitudes: object = None, names: object = None, missing: object = None, variable_names: object = None
) -> dict[str, Any]:
    """The validated per reader settings of the constructor arguments (only those given)."""
    return _check_names(
        {
            k: v
            for k, v in dict(
                longitudes=longitudes, names=names, missing=missing, variable_names=variable_names
            ).items()
            if v is not None
        }
    )


def copy_context_run(func: Callable[..., Any]) -> Callable[..., Any]:
    """``func`` bound to a copy of the calling thread's context, to submit to a thread pool."""
    context = contextvars.copy_context()
    return lambda *args, **kwargs: context.run(func, *args, **kwargs)
