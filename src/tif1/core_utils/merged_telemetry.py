"""One telemetry frame from several laps' payloads.

``Session.get_fastest_laps_tels`` returns ~20 laps in one frame. Their
channels are joined, typed once and handed to the frame with the session
clock already in it: arrays from the native decoder on both backends, orjson
lists on polars (without numpy). The generic route in ``Session`` (a merged
dict typed column by column on pandas, one frame per lap and a concat on
polars) stays the answer for every payload this module does not take.
"""

from __future__ import annotations

from itertools import chain, repeat
from typing import TYPE_CHECKING, Any

from tif1.core_utils.lazy_import import lazy_module

from . import helpers as _h
from .constants import (
    TELEMETRY_RENAME_MAP,
    TELEMETRY_SOURCE_VALUE,
    TELEMETRY_STATUS_VALUE,
    ordered_telemetry_columns,
)
from .json_utils import DictionaryChannel

if TYPE_CHECKING:
    from collections.abc import Sequence

    import numpy as np
    import pandas as pd
    import polars as pl
else:
    np = lazy_module("numpy", globals(), "np")
    pd = lazy_module("pandas", globals(), "pd")
    pl = lazy_module("polars", globals(), "pl")

_AHEAD = "DriverAhead"
_REQUIRED = frozenset({"Time", "Speed", "nGear", "X", "Y", "Z"})
_INTEGER = frozenset({"Brake", "nGear", "DRS"})
_NS_MIN = -(2**63)


def _lap_channels(
    entries: Sequence[tuple[str, int, dict[str, Any]]],
) -> tuple[dict[str, list[Any]], list[int]] | None:
    """``{column: each lap's channel}`` and the lap lengths.

    None unless every lap carries the same channels, all at one length, and
    the ones a telemetry frame always has are there.
    """
    parts: dict[str, list[Any]] = {}
    lengths: list[int] = []
    channel_types = _h._telemetry_channel_types()
    for _driver, _lap, payload in entries:
        if not isinstance(payload, dict):
            return None
        channels = {
            TELEMETRY_RENAME_MAP.get(key, key): values
            for key, values in payload.items()
            if isinstance(values, channel_types)
        }
        sizes = {len(values) for values in channels.values()}
        if len(sizes) != 1 or 0 in sizes:
            return None
        if not parts:
            parts = {name: [] for name in channels}
        elif channels.keys() != parts.keys():
            return None
        for name, values in channels.items():
            parts[name].append(values)
        lengths.append(sizes.pop())
    return (parts, lengths) if parts.keys() >= _REQUIRED else None


def _joined_arrays(parts: dict[str, list[Any]]) -> dict[str, Any] | None:
    """``{column: joined array}`` (``DriverAhead``: the laps' channels as they are).

    None unless every channel is natively decoded and known, with ``Time`` in
    finite float seconds and integer gears, DRS and brake.
    """
    joined: dict[str, Any] = {}
    for name, arrays in parts.items():
        if name == _AHEAD:
            if not all(isinstance(values, DictionaryChannel) for values in arrays):
                return None
            joined[name] = arrays
            continue
        if not all(
            isinstance(values, np.ndarray) and values.dtype in ("int64", "float64")
            for values in arrays
        ):
            return None
        values = np.concatenate(arrays)
        if name == "Time":
            if values.dtype.kind != "f" or not np.isfinite(values).all():
                return None
        elif name in _INTEGER:
            if values.dtype.kind != "i":
                return None
        elif name not in _h._NUMERIC_TELEMETRY_CHANNELS:
            return None
        joined[name] = values
    return joined


def _session_clock(
    time_ns: np.ndarray, clocks: Sequence[tuple[int, int] | None], lengths: list[int]
) -> tuple[np.ndarray, np.ndarray] | None:
    """``(Date, SessionTime)`` as int64 ns, as ``Session._attach_session_clock`` fills them.

    An unknown lap start or date is the int64 minimum; None when no lap start is known.
    """
    if all(clock is None for clock in clocks):
        return None
    starts = np.repeat([_NS_MIN if c is None else c[0] for c in clocks], lengths)
    dates = np.repeat([_NS_MIN if c is None else c[1] for c in clocks], lengths)
    known = (starts != _NS_MIN) & (time_ns != _NS_MIN)
    return (
        np.where(known & (dates != _NS_MIN), time_ns + dates, _NS_MIN),
        np.where(known, time_ns + starts, _NS_MIN),
    )


def merged_pandas_telemetry(
    entries: Sequence[tuple[str, int, dict[str, Any]]],
    clocks: Sequence[tuple[int, int] | None],
) -> pd.DataFrame | None:
    """The laps of ``entries`` as one pandas frame, or None (the generic route decides).

    Args:
        entries: ``(driver, lap, payload)`` per lap.
        clocks: ``Session._lap_clock`` of each entry.
    """
    laps = _lap_channels(entries)
    if laps is None:
        return None
    parts, lengths = laps
    joined = _joined_arrays(parts)
    if joined is None or not _h._td_cast_is_safe(joined["Time"]):
        return None
    columns: dict[str, Any] = {}
    for name, values in joined.items():
        column = (
            _h._merged_native_column(name, values)
            if name == _AHEAD
            else _h._typed_channel_from_array(name, values)
        )
        if column is None:
            return None
        columns[name] = column
    n_rows = sum(lengths)
    columns["Driver"] = np.repeat(np.array([e[0] for e in entries], dtype=object), lengths)
    columns["LapNumber"] = pd.arrays.IntegerArray(
        np.repeat(np.array([e[1] for e in entries], dtype="int64"), lengths),
        np.zeros(n_rows, dtype=bool),
    )
    for name, value in (("Source", TELEMETRY_SOURCE_VALUE), ("Status", TELEMETRY_STATUS_VALUE)):
        # pandas' inferred string column, as the generic route's assignment gives.
        columns[name] = pd.Series([value]).array.take(np.zeros(n_rows, dtype=np.intp))
    clock = _session_clock(columns["Time"].view("i8"), clocks, lengths)
    if clock is not None:
        columns["Date"] = clock[0].view("M8[ns]")
        columns["SessionTime"] = clock[1].view("m8[ns]")
    ordered = ordered_telemetry_columns(list(columns))
    return _h._pb._frame_from_columns([columns[name] for name in ordered], ordered, n_rows)


def merged_polars_telemetry(
    entries: Sequence[tuple[str, int, dict[str, Any]]],
    clocks: Sequence[tuple[int, int] | None],
) -> pl.DataFrame | None:
    """The laps of ``entries`` as one polars frame, or None (the generic route decides).

    The values and dtypes of the per-lap frames concatenated, without a query
    plan and in one chunk. Arguments as :func:`merged_pandas_telemetry`.
    """
    laps = _lap_channels(entries)
    if laps is None:
        return None
    parts, lengths = laps
    if type(parts["Time"][0]) is list:
        return _polars_from_lists(entries, clocks, parts, lengths)
    joined = _joined_arrays(parts)
    if joined is None:
        return None
    n_rows = sum(lengths)
    time_ns = np.round(joined["Time"] * 1_000_000_000).astype("int64")
    series: dict[str, Any] = {}
    for name, values in joined.items():
        if name == "Time":
            column = pl.Series(name, time_ns.view("m8[ns]"))
        elif name == _AHEAD:
            column = _polars_driver_ahead(values)
        else:
            column = _h._polars_typed_channel(name, values)
        if column is None:
            return None
        series[name] = column
    laps_of_rows = np.repeat(np.arange(len(entries)), lengths)
    series["Driver"] = pl.Series("Driver", [e[0] for e in entries], dtype=pl.String)[laps_of_rows]
    series["LapNumber"] = pl.Series(
        "LapNumber", np.repeat(np.array([e[1] for e in entries], dtype="int64"), lengths)
    )
    for name, value in (("Source", TELEMETRY_SOURCE_VALUE), ("Status", TELEMETRY_STATUS_VALUE)):
        series[name] = _h._polars_constant_categorical(name, value, n_rows)
    clock = _session_clock(time_ns, clocks, lengths)
    if clock is not None:
        # Casts, not ``m8``/``M8`` views: polars would read the int64 minimum
        # as null there, and the generic route keeps it.
        series["Date"] = pl.Series("Date", clock[0]).cast(pl.Datetime("ns"))
        series["SessionTime"] = pl.Series("SessionTime", clock[1]).cast(pl.Duration("ns"))
    return pl.DataFrame([series[name] for name in ordered_telemetry_columns(list(series))])


def _polars_driver_ahead(channels: list[DictionaryChannel]) -> Any:
    """The laps' ``DriverAhead`` channels as one ``String`` Series (one eager gather)."""
    categories: list[str | None] = []
    codes: list[np.ndarray] = []
    for channel in channels:
        lap_codes, lap_categories = _h._without_null_categories(channel)
        codes.append(np.where(lap_codes < 0, -1, lap_codes + len(categories)))
        categories.extend(lap_categories)
    categories.append(None)  # the slot code -1 indexes: nobody ahead
    return pl.Series(_AHEAD, categories, dtype=pl.String)[np.concatenate(codes)]


def _polars_from_lists(
    entries: Sequence[tuple[str, int, dict[str, Any]]],
    clocks: Sequence[tuple[int, int] | None],
    parts: dict[str, list[Any]],
    lengths: list[int],
) -> pl.DataFrame | None:
    """:func:`merged_polars_telemetry` for orjson lists, without numpy.

    The first batch of a polars process that has not imported numpy: the
    channels are typed as a lone lap's are (``_polars_list_channel``).
    """
    if not all(type(values) is list for laps in parts.values() for values in laps):
        return None
    n_rows = sum(lengths)
    series: dict[str, Any] = {}
    time_ns: list[int] = []
    for name, laps in parts.items():
        values = list(chain.from_iterable(laps))
        if name == "Time":
            if not set(map(type, values)) <= {int, float} or not (
                min(values) > -9.0e9 and max(values) < 9.0e9
            ):
                return None
            # A NaN raises here, and the caller takes the generic route.
            time_ns = [round(float(x) * 1_000_000_000) for x in values]
            column = _int64_as(name, time_ns, pl.Duration("ns"))
        else:
            column = _polars_list_channels(name, laps, values)
        if column is None:
            return None
        series[name] = column
    series["Driver"] = pl.Series("Driver", _per_row([e[0] for e in entries], lengths), pl.String)
    series["LapNumber"] = pl.Series(
        "LapNumber", _per_row([int(e[1]) for e in entries], lengths), pl.Int64
    )
    for name, value in (("Source", TELEMETRY_SOURCE_VALUE), ("Status", TELEMETRY_STATUS_VALUE)):
        series[name] = _h._polars_constant_categorical(name, value, n_rows)
    if any(clock is not None for clock in clocks):
        starts = _per_row([_NS_MIN if c is None else c[0] for c in clocks], lengths)
        dates = _per_row([_NS_MIN if c is None else c[1] for c in clocks], lengths)
        for name, offsets, dtype in (
            ("Date", dates, pl.Datetime("ns")),
            ("SessionTime", starts, pl.Duration("ns")),
        ):
            values = [
                _NS_MIN if offset == _NS_MIN else ns + offset
                for ns, offset in zip(time_ns, offsets, strict=True)
            ]
            series[name] = _int64_as(name, values, dtype)
    return pl.DataFrame([series[name] for name in ordered_telemetry_columns(list(series))])


def _per_row(values: list[Any], lengths: list[int]) -> list[Any]:
    """``numpy.repeat(values, lengths)`` as a list."""
    return list(chain.from_iterable(map(repeat, values, lengths)))


def _int64_as(name: str, values: list[int], dtype: Any) -> Any:
    return pl.Series(name, values, dtype=pl.Int64).cast(dtype)


def _polars_list_channels(name: str, laps: list[list[Any]], values: list[Any]) -> Any:
    """The laps' orjson channel ``name`` as one Series, or None when a lap's is not clean.

    ``values`` is the laps joined. A lap whose every sample is None (nobody
    ahead) is a null ``Float64`` channel, a None among numbers is not clean.
    """
    column = _h._polars_list_channel(name, values)
    if column is not _h._UNHANDLED:
        return column
    if name not in _h._NUMERIC_TELEMETRY_CHANNELS:
        return None
    columns = [_h._polars_list_channel(name, lap) for lap in laps]
    if any(lap is _h._UNHANDLED for lap in columns):
        return None
    return pl.concat([lap.cast(pl.Float64) for lap in columns], rechunk=True)
