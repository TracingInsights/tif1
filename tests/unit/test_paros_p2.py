"""Paros P2: the polars frames of a wave are cut from one frame per driver.

``Session._grouped_lap_frames`` (polars) joins the natively decoded laps of a driver
and slices each lap out of that frame. Every frame must be the one the
per-lap builder gives (schema, values, nulls, flags), every payload the joined
builder does not take must be left to the per-lap builder, and a frame-tier
row written from the slices must read back as the same laps. Nothing here
reaches the network.
"""

from __future__ import annotations

import datetime as dt
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import pytest

import tif1
from tif1.cache import Cache, _join_frame_writers
from tif1.core import Session
from tif1.core_utils import helpers
from tif1.core_utils.json_utils import DictionaryChannel
from tif1.models_polars import PolarsTelemetry

DRIVERS = ("VER", "NOR")
LAPS = (1, 2, 3, 4, 5)
_START = dt.datetime(2025, 4, 13, 15)  # noqa: DTZ001 - naive, as the session clock


def _payload(n: int, seed: int, **changes: Any) -> dict[str, Any]:
    """A natively decoded lap payload; ``name=None`` drops a channel."""
    rng = np.random.default_rng(seed)
    floats = ("rpm", "speed", "throttle", "distance", "rel_distance", "x", "y", "z")
    payload: dict[str, Any] = {
        "time": np.round(np.cumsum(rng.random(n)), 3),
        **{name: rng.random(n) * 300 for name in floats},
        **{name: rng.random(n) for name in ("acc_x", "acc_y", "acc_z")},
        "gear": rng.integers(0, 9, n),
        "drs": rng.integers(0, 14, n),
        "brake": rng.integers(0, 2, n),
        "driver_ahead": DictionaryChannel(
            rng.integers(-1, 3, n).astype(np.int32), ["1", "None", f"{seed}"]
        ),
        "distance_to_driver_ahead": np.where(rng.random(n) < 0.3, np.nan, rng.random(n)),
        "dataKey": "scalar",
    }
    payload.update(changes)
    return {name: values for name, values in payload.items() if values is not None}


def _table(*, no_start: tuple[int, ...] = (), no_date: tuple[int, ...] = ()) -> pl.DataFrame:
    refs = [(driver, lap) for driver in DRIVERS for lap in LAPS]
    return pl.DataFrame(
        {
            "Driver": [driver for driver, _ in refs],
            "LapNumber": [lap for _, lap in refs],
            "LapTime": [dt.timedelta(seconds=90 - lap) for _, lap in refs],
            "LapStartTime": [
                None if lap in no_start else dt.timedelta(seconds=100 * lap) for _, lap in refs
            ],
            "LapStartDate": [
                None if lap in no_date else _START + dt.timedelta(seconds=100 * lap)
                for _, lap in refs
            ],
        },
        schema_overrides={
            "LapNumber": pl.Float64,
            "LapTime": pl.Duration("ns"),
            "LapStartTime": pl.Duration("ns"),
            "LapStartDate": pl.Datetime("ns"),
        },
    )


def _session(laps: Any = None, *, lib: str = "polars", cache: bool = False) -> Session:
    session = Session(2025, "Bahrain Grand Prix", "Race", enable_cache=cache, lib=lib)
    session._laps = _table() if laps is None else laps
    return session


def _entries(changes: dict[tuple[str, int], dict[str, Any]] | None = None) -> list[Any]:
    """Every lap of the table; ``changes`` edits the payload of single laps."""
    changes = changes or {}
    return [
        (driver, lap, _payload(30 + 7 * lap, 10 * d + lap, **changes.get((driver, lap), {})))
        for d, driver in enumerate(DRIVERS)
        for lap in LAPS
    ]


def _single(session: Session, entry: tuple[str, int, Any]) -> Any:
    driver, lap, payload = entry
    return helpers._create_telemetry_df(
        payload, driver, lap, "polars", clock=session._lap_clock(driver, lap)
    )


def _assert_same(left: Any, right: Any) -> None:
    assert left.schema == right.schema
    assert left.columns == right.columns
    assert left.equals(right)
    assert left.n_chunks("all") == right.n_chunks("all")
    for name in left.columns:
        a, b = left[name], right[name]
        assert a.flags == b.flags, name
        assert a.null_count() == b.null_count(), name
        if a.dtype.is_temporal():  # to_list() would drop the nanoseconds
            a, b = a.cast(pl.Int64), b.cast(pl.Int64)
        assert repr(a.to_list()) == repr(b.to_list()), name


def _nobody(n: int) -> DictionaryChannel:
    return DictionaryChannel(np.zeros(n, dtype=np.int32), ["None"])


def _rows(lap: int) -> int:
    return 30 + 7 * lap


#: name -> (payload changes, laps of VER the joined builder must leave alone).
CASES: dict[str, tuple[dict[tuple[str, int], dict[str, Any]], set[int]]] = {
    "clean": ({}, set()),
    "nobody ahead on one lap": (
        {
            ("VER", 2): {
                "driver_ahead": _nobody(_rows(2)),
                "distance_to_driver_ahead": np.full(_rows(2), np.nan),
            }
        },
        set(),
    ),
    "no category at all": (
        {("VER", 3): {"driver_ahead": DictionaryChannel(np.full(_rows(3), -1, np.int32), [])}},
        set(),
    ),
    "codes from the end": (
        {
            ("VER", 3): {
                "driver_ahead": DictionaryChannel(
                    np.resize(np.array([-3, -2, -1, 0, 1], np.int32), _rows(3)), ["44", "16"]
                )
            }
        },
        set(),
    ),
    "a code outside its categories": (
        {("VER", 3): {"driver_ahead": DictionaryChannel(np.full(_rows(3), 7, np.int32), ["44"])}},
        set(LAPS),
    ),
    "NaN samples": ({("VER", 1): {"speed": np.full(_rows(1), np.nan)}}, set()),
    "integer speed on one lap": ({("VER", 4): {"speed": np.arange(_rows(4))}}, {4}),
    "integer speed on two laps": (
        {("VER", 4): {"speed": np.arange(_rows(4))}, ("VER", 5): {"speed": np.arange(_rows(5))}},
        set(),
    ),
    "float gear on one lap": ({("VER", 2): {"gear": np.full(_rows(2), 3.0)}}, {2}),
    "float gear on two laps": (
        {
            ("VER", 2): {"gear": np.full(_rows(2), 3.0)},
            ("VER", 3): {"gear": np.full(_rows(3), 3.0)},
        },
        {2, 3},
    ),
    "boolean brake": (
        {("VER", lap): {"brake": np.arange(_rows(lap)) % 2 == 0} for lap in LAPS},
        set(),
    ),
    "no position": ({("VER", lap): {"x": None, "y": None, "z": None} for lap in LAPS}, set()),
    "no time": ({("VER", lap): {"time": None} for lap in LAPS}, set(LAPS)),
    "integer time": (
        {("VER", lap): {"time": np.arange(_rows(lap))} for lap in LAPS},
        set(),
    ),
    "a time that is not finite": (
        {("VER", 5): {"time": np.where(np.arange(_rows(5)) == 3, np.inf, 1.0)}},
        set(LAPS),
    ),
    "a lap of lists": (
        {("VER", 2): {name: [1.0] * _rows(2) for name in ("time", "speed", "x", "y", "z")}},
        {2},
    ),
    "a list channel": ({("VER", 2): {"driver_ahead": ["4"] * _rows(2)}}, {2}),
    "a ragged lap": ({("VER", 3): {"speed": np.zeros(3)}}, {3}),
    "an empty lap": (
        {("VER", 3): {name: np.zeros(0) for name in _payload(1, 1) if name != "dataKey"}},
        {3},
    ),
    "an unknown channel": (
        {("VER", lap): {"mystery": np.zeros(_rows(lap))} for lap in LAPS},
        set(LAPS),
    ),
    "a dictionary channel elsewhere": (
        {("VER", lap): {"speed": _nobody(_rows(lap))} for lap in LAPS},
        set(LAPS),
    ),
    "the same column under two keys": (
        {("VER", lap): {"Time": np.arange(_rows(lap)) * 1.0} for lap in LAPS},
        set(LAPS),
    ),
    "a 2-D array": ({("VER", 1): {"speed": np.zeros((_rows(1), 1))}}, {1}),
    "text in an array": ({("VER", 1): {"speed": np.array(["x"] * _rows(1))}}, {1}),
}


@pytest.mark.parametrize("case", CASES)
def test_joined_frames_are_the_single_builds(case: str) -> None:
    changes, alone = CASES[case]
    session = _session()
    entries = _entries(changes)
    joined = helpers._polars_joined_telemetry_frames(entries, session._lap_clock)
    expected = {
        position
        for position, (driver, lap, _payload_) in enumerate(entries)
        if driver != "VER" or lap not in alone
    }
    assert set(joined) == expected
    for position, frame in joined.items():
        assert type(frame) is pl.DataFrame
        _assert_same(frame, _single(session, entries[position]))


def test_a_lap_without_start_is_left_and_an_unknown_date_is_null() -> None:
    session = _session(_table(no_start=(2,), no_date=(4,)))
    entries = _entries()
    joined = helpers._polars_joined_telemetry_frames(entries, session._lap_clock)
    assert {entries[position][:2] for position in joined} == {
        (driver, lap) for driver in DRIVERS for lap in LAPS if lap != 2
    }
    for position, frame in joined.items():
        single = _single(session, entries[position])
        _assert_same(frame, single)
        if entries[position][1] == 4:
            assert frame["Date"].null_count() == frame.height
        else:
            assert frame["Date"].null_count() == 0


def test_one_lap_per_driver_is_not_joined() -> None:
    session = _session()
    entries = [entry for entry in _entries() if entry[1] == 3]
    assert helpers._polars_joined_telemetry_frames(entries, session._lap_clock) == {}
    assert helpers._polars_joined_telemetry_frames(_entries()[:1], session._lap_clock) == {}


def test_laps_in_any_order_and_twice() -> None:
    session = _session()
    entries = _entries()
    entries = entries[::-1] + entries[:3]
    joined = helpers._polars_joined_telemetry_frames(entries, session._lap_clock)
    assert set(joined) == set(range(len(entries)))
    for position, frame in joined.items():
        _assert_same(frame, _single(session, entries[position]))


def test_odd_references_are_left() -> None:
    session = _session()
    entries = _entries()
    entries[1] = (entries[1][0], np.int64(entries[1][1]), entries[1][2])
    entries[2] = (entries[2][0], float(entries[2][1]), entries[2][2])
    entries[3] = (entries[3][0], entries[3][1], None)
    joined = helpers._polars_joined_telemetry_frames(entries, session._lap_clock)
    assert set(joined) == set(range(len(entries))) - {1, 2, 3}


def test_frames_from_payloads_gives_the_same_session_frames(monkeypatch) -> None:
    changes = {("VER", 4): {"speed": np.arange(_rows(4))}, ("NOR", 2): {"gear": np.full(44, 3.0)}}
    entries = _entries(changes)
    joined_session, plain_session = _session(), _session()
    monkeypatch.setattr(plain_session, "_grouped_lap_frames", lambda _entries: {})
    calls: list[int] = []
    build = helpers._create_telemetry_df

    def counted(*args: Any, **kwargs: Any) -> Any:
        calls.append(args[2])
        return build(*args, **kwargs)

    monkeypatch.setattr("tif1.core._create_telemetry_df", counted)
    joined_map: dict[Any, Any] = {}
    joined_out = joined_session._frames_from_payloads(entries, joined_map)
    assert calls == [4, 2]  # the two laps with dtypes of their own
    plain_map: dict[Any, Any] = {}
    plain_out = plain_session._frames_from_payloads(entries, plain_map)
    assert list(joined_map) == list(plain_map) == [(d, lap) for d, lap, _ in entries]
    assert [(d, lap) for d, lap, _ in joined_out] == [(d, lap) for d, lap, _ in plain_out]
    for ref, frame in joined_map.items():
        assert type(frame) is PolarsTelemetry
        assert frame.session is joined_session
        assert frame.driver == ref[0]
        assert joined_session._memo.get("telemetry_df", ref) is frame
        _assert_same(frame, plain_map[ref])


def test_the_stored_rows_read_back_as_the_same_laps(tmp_path, monkeypatch) -> None:
    entries = _entries()
    refs = [(driver, lap) for driver, lap, _ in entries]
    read: dict[str, dict[Any, Any]] = {}
    for name in ("joined", "plain"):
        cache = Cache(tmp_path / name)
        monkeypatch.setattr("tif1.core.get_cache", lambda cache=cache: cache)
        session = _session(cache=True)
        if name == "plain":
            monkeypatch.setattr(session, "_grouped_lap_frames", lambda _entries: {})
        session._schedule_frame_materialization(session._frames_from_payloads(entries, {}))
        _join_frame_writers()
        read[name] = cache.get_telemetry_frames_batch(
            session.year, session.gp, session.session, refs, lib="polars"
        )
        cache.close()
    assert set(read["joined"]) == set(read["plain"]) == set(refs)
    for ref in refs:
        _assert_same(read["joined"][ref], read["plain"][ref])


def test_lists_without_numpy_are_not_joined() -> None:
    """A polars process that has not imported numpy stays without it."""
    code = """
import sys
from tif1.core_utils import helpers
lap = {"time": [0.0, 0.5], "speed": [1.0, 2.0], "x": [1.0, 2.0], "y": [1.0, 2.0], "z": [1.0, 2.0]}
entries = [("VER", 1, dict(lap)), ("VER", 2, dict(lap))]
assert helpers._polars_joined_telemetry_frames(entries, lambda driver, lap: (0, 0)) == {}
assert "numpy" not in sys.modules, "numpy was imported"
assert "pandas" not in sys.modules, "pandas was imported"
"""
    src = str(Path(tif1.__file__).resolve().parents[1])
    env = dict(os.environ, PYTHONPATH=src, TIF1_DISABLE_NATIVE="1")
    result = subprocess.run(
        [sys.executable, "-c", code], env=env, capture_output=True, text=True, check=False
    )
    assert result.returncode == 0, result.stderr


def test_payloads_are_left_as_they_were() -> None:
    session = _session()
    entries = _entries()
    before = [dict(payload) for _driver, _lap, payload in entries]
    assert helpers._polars_joined_telemetry_frames(entries, session._lap_clock)
    for saved, (_driver, _lap, payload) in zip(before, entries, strict=True):
        assert payload.keys() == saved.keys()
        assert all(payload[key] is saved[key] for key in saved)
