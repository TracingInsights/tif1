"""Polars frames from flattened Ergast columns, without pandas (Mycenae M5).

``result_type="polars"`` used to build a pandas frame and convert it through
Arrow, which imported pandas and pyarrow (~450 ms) in a polars process. The
columns of :func:`tif1.ergast.structure.flatten_rows` hold one Python type
each, so :func:`columns_to_polars` types them directly, with the dtypes and
nulls ``pl.from_pandas(pd.DataFrame(columns))`` gives. A column outside those
clean cases (mixed types, integers beyond 64 bits) sends the whole frame
through pandas, which then decides (or raises) as before.
"""

from __future__ import annotations

import datetime as dt
import math
from typing import TYPE_CHECKING, Any

from tif1.core_utils.runtime import import_supported_polars

if TYPE_CHECKING:
    import polars as pl

_NONE = type(None)
_EPOCH = dt.datetime(1970, 1, 1)  # noqa: DTZ001 - Ergast dates are naive
_MICROSECOND = dt.timedelta(microseconds=1)
_INT64_LIMIT = 1 << 63
_polars: Any = None


class _UnhandledError(Exception):
    """A column pandas has to type."""


def _series(pl: Any, name: str, values: list) -> pl.Series:
    """``values`` as the Series the pandas route builds; :class:`_UnhandledError` when unsure."""
    kinds = set(map(type, values))
    if kinds == {float}:
        return pl.Series(name, [None if math.isnan(v) else v for v in values], dtype=pl.Float64)
    if float in kinds:
        # Floats beside another type are the NaN of rows without the column.
        if any(type(v) is float and not math.isnan(v) for v in values):
            raise _UnhandledError(name)
        kinds.discard(float)
        if kinds == {int}:
            # A gap makes pandas' integer column a float one.
            values = [None if type(v) is float else float(v) for v in values]
            return pl.Series(name, values, dtype=pl.Float64)
        values = [None if type(v) is float else v for v in values]
        if kinds == {_NONE}:
            return pl.Series(name, values, dtype=pl.Float64)
    if kinds == {_NONE}:
        # Arrow reads pandas' object column of missing values as strings.
        return pl.Series(name, values, dtype=pl.String)
    nullable = _NONE in kinds
    kinds.discard(_NONE)
    if len(kinds) != 1:
        raise _UnhandledError(name)
    kind = kinds.pop()
    if kind is str:
        return pl.Series(name, values, dtype=pl.String)
    if kind is int and not nullable:
        if min(values) < -_INT64_LIMIT or max(values) >= _INT64_LIMIT:
            raise _UnhandledError(name)
        return pl.Series(name, values, dtype=pl.Int64)
    # Temporal columns are built from their physical integers.
    if kind is dt.timedelta:
        ticks = [None if v is None else v // _MICROSECOND for v in values]
        return pl.Series(name, ticks, dtype=pl.Duration("us"))
    if kind is dt.datetime:
        if any(v is not None and v.tzinfo is not None for v in values):
            raise _UnhandledError(name)
        ticks = [None if v is None else (v - _EPOCH) // _MICROSECOND for v in values]
        return pl.Series(name, ticks, dtype=pl.Datetime("us"))
    if kind is dt.time:
        # Arrow drops the UTC marker of an Ergast time: the wall clock stays.
        ticks = [
            None
            if v is None
            else ((v.hour * 60 + v.minute) * 60 + v.second) * 1_000_000_000 + v.microsecond * 1000
            for v in values
        ]
        return pl.Series(name, ticks, dtype=pl.Time)
    if kind is list and {type(item) for v in values if v is not None for item in v} == {str}:
        return pl.Series(name, values, dtype=pl.List(pl.String))
    raise _UnhandledError(name)


def _load_polars() -> Any:
    """The supported polars module (``None`` without one), resolved once."""
    global _polars
    if _polars is None:
        _polars = import_supported_polars()
    return _polars


def native_frame(columns: dict[str, list]) -> pl.DataFrame | None:
    """``columns`` as a polars frame, or ``None`` when pandas has to build it."""
    pl = _load_polars()
    if pl is None or len({len(values) for values in columns.values()}) > 1:
        return None
    try:
        return pl.DataFrame([_series(pl, name, values) for name, values in columns.items()])
    except _UnhandledError:
        return None


def columns_to_polars(columns: dict[str, list]) -> pl.DataFrame:
    """The polars frame of flattened Ergast ``columns`` (dict of equal-length lists)."""
    frame = native_frame(columns)
    if frame is not None:
        return frame
    from tif1.core_utils.lazy_import import import_promoted

    pd: Any = import_promoted("pandas")
    from tif1.core_utils.backend_conversion import pandas_to_polars

    return pandas_to_polars(pd.DataFrame(columns))


__all__ = ["columns_to_polars", "native_frame"]
