"""Paros P1: the pandas frames of a telemetry wave are built per driver from joined arrays.

A grouped frame must equal the lap-by-lap one in class, columns, dtypes, blocks and
values, share nothing with another lap or with its payload, and give the same row in
the frame tier. A payload the grouped builder does not take is built lap by lap.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
import pytest
from pandas.testing import assert_frame_equal

from tif1.core import Session
from tif1.core_utils import frame_narrow, helpers
from tif1.core_utils.frame_codec import (
    _driver_header,
    decode_driver_frames,
    encode_driver_frames,
    encode_driver_row,
)
from tif1.core_utils.helpers import _create_telemetry_df, _grouped_telemetry_frames
from tif1.core_utils.json_utils import DictionaryChannel
from tif1.models import Telemetry

NOBODY_AHEAD = {
    "driver_ahead": lambda n: DictionaryChannel(np.zeros(n, dtype=np.int32), ["None"]),
    "distance_to_driver_ahead": lambda n: np.full(n, np.nan),
}


def _payload(n: int, seed: int, **changes: Any) -> dict[str, Any]:
    """A natively decoded lap payload; a callable change gets ``n``, None drops a channel."""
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
    for name, value in changes.items():
        payload[name] = value(n) if callable(value) else value
    return {name: values for name, values in payload.items() if values is not None}


def _session() -> Session:
    """VER with laps 1-8 and NOR with laps 1-4; NOR has no lap start for lap 4."""
    drivers = ["VER"] * 8 + ["NOR"] * 4
    numbers = [float(lap) for lap in range(1, 9)] + [1.0, 2.0, 3.0, 4.0]
    starts = [3600.5 + 90.25 * i for i in range(12)]
    starts[11] = None
    first = pd.Timestamp("2025-04-13 15:00:00.123")
    dates = [first + pd.Timedelta(seconds=90 * i) for i in range(12)]
    dates[2] = pd.NaT  # a lap whose date is unknown: SessionTime is known, Date is not
    laps = pd.DataFrame(
        {
            "Driver": drivers,
            "LapNumber": numbers,
            "LapStartTime": pd.to_timedelta(starts, unit="s").astype("timedelta64[ns]"),
            "LapStartDate": pd.Series(dates).astype("datetime64[ns]"),
        }
    )
    session = Session(2025, "Bahrain Grand Prix", "Race", enable_cache=False, lib="pandas")
    session._laps = laps
    return session


def _wave() -> list[tuple[str, int, dict[str, Any]]]:
    time_with_gap = lambda n: np.r_[np.nan, np.round(np.arange(1, n) * 0.24, 3)]  # noqa: E731
    return [
        ("VER", 1, _payload(40, 1)),
        ("VER", 2, _payload(55, 2, time=time_with_gap)),
        ("VER", 3, _payload(1, 3)),
        ("VER", 4, _payload(30, 4, **NOBODY_AHEAD)),
        ("NOR", 1, _payload(25, 5, rpm=lambda n: np.arange(n) + 9000)),
        ("VER", 5, _payload(70, 6)),
        ("VER", 6, _payload(33, 7, **NOBODY_AHEAD)),
        ("NOR", 2, _payload(48, 8, rpm=lambda n: np.arange(n) + 9000, drs=None)),
        ("NOR", 3, _payload(48, 9, rpm=lambda n: np.arange(n) + 9000)),
        ("VER", 7, _payload(20, 10, speed=lambda n: np.arange(n), x=lambda n: -np.arange(n))),
        ("VER", 8, _payload(21, 11, speed=lambda n: np.arange(n), x=lambda n: -np.arange(n))),
    ]


def _lap_by_lap(session: Session, entries: list[tuple[str, int, Any]]) -> dict[Any, Any]:
    frames = {}
    for driver, lap, payload in entries:
        frame = _create_telemetry_df(
            payload, driver, lap, "pandas", clock=session._lap_clock(driver, lap)
        )
        if frame is not None and not frame.empty:
            frames[driver, lap] = session._session_telemetry(frame, driver)
    return frames


def _blocks(frame: pd.DataFrame) -> list[tuple[Any, ...]]:
    return [
        (
            type(block).__name__,
            type(block.values).__name__,
            block.mgr_locs.as_array.tolist(),
            str(block.values.dtype),
            tuple(block.values.shape),
        )
        for block in frame._mgr.blocks
    ]


def _assert_same(actual: Any, expected: Any) -> None:
    assert type(actual) is type(expected) is Telemetry
    assert_frame_equal(actual, expected, check_exact=True, check_column_type=True)
    assert type(actual.index) is type(expected.index)
    assert actual.columns.dtype == expected.columns.dtype
    assert _blocks(actual) == _blocks(expected)
    assert sorted(vars(actual)) == sorted(vars(expected))
    assert actual.session is expected.session
    assert actual.driver == expected.driver
    for name in actual.columns:
        assert type(actual[name].array) is type(expected[name].array), name


def test_grouped_frames_equal_the_lap_by_lap_frames():
    session = _session()
    wave = _wave()
    expected = _lap_by_lap(session, wave)
    grouped = session._grouped_lap_frames(wave)
    # NOR lap 2 has other channels than its neighbours: a group of one is built alone.
    assert sorted(grouped) == [0, 1, 2, 3, 4, 5, 6, 8, 9, 10]
    actual: dict[Any, Any] = {}
    written = session._frames_from_payloads(wave, actual)
    assert list(actual) == [(driver, lap) for driver, lap, _payload in wave]
    assert [(driver, lap) for driver, lap, _frame in written] == list(actual)
    for ref, frame in expected.items():
        _assert_same(actual[ref], frame)
        assert session._memo.get("telemetry_df", ref) is actual[ref]
    # The layouts the wave must cover: text and empty DriverAhead, integer channels.
    assert str(actual["VER", 1]["DriverAhead"].dtype) == "str"
    assert actual["VER", 4]["DriverAhead"].dtype == object
    assert actual["VER", 7]["Speed"].dtype == "int64"
    assert actual["VER", 2]["SessionTime"].isna().tolist() == [True] + [False] * 54
    assert actual["VER", 3]["Date"].isna().all()
    assert not actual["VER", 3]["SessionTime"].isna().any()


def _declined(name: str) -> list[tuple[str, int, dict[str, Any]]]:
    wave = [("VER", lap, _payload(30 + lap, lap)) for lap in range(1, 5)]
    changes: dict[str, Any] = {
        "list channel": {"speed": lambda n: [float(i) for i in range(n)]},
        "unknown channel": {"tyre_temp": lambda n: np.arange(n, dtype="float64")},
        "float gear": {"gear": lambda n: np.arange(n, dtype="float64")},
        "integer time": {"time": lambda n: np.arange(n)},
        "short channel": {"speed": lambda n: np.arange(n - 1, dtype="float64")},
        "narrow integers": {"rpm": lambda n: np.arange(n, dtype="int32")},
        "text channel": {"rpm": lambda n: DictionaryChannel(np.zeros(n, dtype=np.int32), ["a"])},
        "no samples": {name: np.zeros(0) for name in _payload(1, 1) if name != "dataKey"},
        "not a payload": {},
        "infinite time": {"time": lambda n: np.r_[np.inf, np.arange(1.0, n)]},
    }
    payload: Any = _payload(32, 2, **changes[name])
    if name == "no samples":
        payload["driver_ahead"] = DictionaryChannel(np.zeros(0, dtype=np.int32), [])
    if name == "not a payload":
        payload = None
    wave[1] = ("VER", 2, payload)
    return wave


@pytest.mark.parametrize(
    "name",
    [
        "list channel",
        "unknown channel",
        "float gear",
        "integer time",
        "short channel",
        "narrow integers",
        "text channel",
        "no samples",
        "not a payload",
        "infinite time",
    ],
)
def test_a_lap_that_is_not_taken_is_built_lap_by_lap(name):
    session = _session()
    wave = _declined(name)
    expected = _lap_by_lap(session, wave)
    grouped = session._grouped_lap_frames(wave)
    # An infinite time is found in the joined column: pandas casts that group's laps itself.
    assert sorted(grouped) == ([] if name == "infinite time" else [0, 2, 3])
    actual: dict[Any, Any] = {}
    session._frames_from_payloads(wave, actual)
    assert list(actual) == list(expected)
    for ref, frame in expected.items():
        _assert_same(actual[ref], frame)


def test_laps_without_a_clock_and_lone_laps_are_built_lap_by_lap():
    session = _session()
    wave = [("NOR", lap, _payload(20 + lap, lap)) for lap in (3, 4)]
    assert session._lap_clock("NOR", 4) is None
    assert session._grouped_lap_frames(wave) == {}  # one lap with a clock is no group
    assert session._grouped_lap_frames(wave[:1]) == {}
    actual: dict[Any, Any] = {}
    session._frames_from_payloads(wave, actual)
    expected = _lap_by_lap(session, wave)
    assert list(actual) == list(expected) == [("NOR", 3), ("NOR", 4)]
    for ref, frame in expected.items():
        _assert_same(actual[ref], frame)


def test_other_lap_numbers_and_backends_are_not_grouped():
    wave = [("VER", lap, _payload(20, lap), (1, 2)) for lap in (1, 2)]
    assert sorted(_grouped_telemetry_frames(wave)) == [0, 1]
    odd = [(driver, np.int64(lap), payload, clock) for driver, lap, payload, clock in wave]
    assert _grouped_telemetry_frames(odd) == {}
    polars = Session(2025, "Bahrain Grand Prix", "Race", enable_cache=False, lib="polars")
    assert polars._grouped_lap_frames([entry[:3] for entry in wave]) == {}


def test_without_the_block_route_every_lap_is_built_lap_by_lap(monkeypatch):
    from tif1.core_utils import frame_codec

    monkeypatch.setattr(frame_codec, "_FAST_LAP_FRAMES", False)
    session = _session()
    wave = _wave()
    assert session._grouped_lap_frames(wave) == {}
    actual: dict[Any, Any] = {}
    session._frames_from_payloads(wave, actual)
    for ref, frame in _lap_by_lap(session, wave).items():
        _assert_same(actual[ref], frame)


def test_a_failing_group_is_left_to_the_lap_by_lap_builder(monkeypatch):
    session = _session()
    wave = _wave()
    expected = _lap_by_lap(session, wave)

    def fail(*_args: Any, **_kwargs: Any) -> Any:
        raise ValueError("no joined text column")

    monkeypatch.setattr(helpers, "_grouped_driver_ahead", fail)
    grouped = session._grouped_lap_frames(wave)
    assert sorted(grouped) == [3, 6]  # the group without a text column
    actual: dict[Any, Any] = {}
    session._frames_from_payloads(wave, actual)
    for ref, frame in expected.items():
        _assert_same(actual[ref], frame)


def _state(frames: dict[Any, Any], wave: list[Any], skip: Any) -> list[Any]:
    state: list[Any] = []
    for ref, frame in frames.items():
        if ref != skip:
            state.append(frame.to_dict("list"))
    for _driver, _lap, payload in wave:
        for values in payload.values():
            if isinstance(values, np.ndarray):
                state.append(values.tobytes())
            elif isinstance(values, DictionaryChannel):
                state.append((values.codes.tobytes(), list(values.categories)))
    return state


def test_an_edit_of_one_lap_reaches_no_other_lap_and_no_payload():
    session = _session()
    wave = _wave()
    frames: dict[Any, Any] = {}
    session._frames_from_payloads(wave, frames)
    victim = ("VER", 5)
    before = repr(_state(frames, wave, victim))
    frame = frames[victim]
    for block in frame._mgr.blocks:
        values = block.values
        if hasattr(values, "_mask"):
            values._data[...] = 99
            values._mask[...] = True
        elif hasattr(values, "_pa_array"):
            continue  # Arrow buffers are immutable
        else:
            array = np.asarray(getattr(values, "_ndarray", values))
            assert array.flags.writeable
            if array.dtype == object:
                array[...] = "edited"
            elif array.dtype == bool:
                array[...] = ~array
            else:
                array.view("int64")[...] = 7
    frame.loc[0, "DriverAhead"] = "99"
    assert frame["Speed"].to_numpy().view("int64").tolist() == [7] * len(frame)
    assert frame["nGear"].isna().all()
    assert repr(_state(frames, wave, victim)) == before


def test_the_frame_tier_row_is_the_lap_by_lap_row():
    session = _session()
    wave = [entry for entry in _wave() if entry[0] == "VER"]
    expected = _lap_by_lap(session, wave)
    actual: dict[Any, Any] = {}
    session._frames_from_payloads(wave, actual)

    def row(frames: dict[Any, Any]) -> tuple[Any, bytes]:
        """The widened row's header and body (equal rows may pickle shared objects apart)."""
        by_lap = [(lap, frame) for (_driver, lap), frame in frames.items()]
        prefix, content, unsupported = encode_driver_row(by_lap)
        assert content is not None
        assert unsupported == []
        blob = bytearray(content)
        if prefix:
            plan, _ = frame_narrow.split_row(bytes(prefix))
            blob.extend(b"\0" * (plan[0] - len(blob)))
            frame_narrow.expand(plan, blob)
        header, start = _driver_header(memoryview(blob))
        return header, bytes(blob[start:])

    assert row(actual) == row(expected)
    # What the next process reads back: narrowed rows are widened by the cache, so
    # the plain blob is decoded here.
    blob, unsupported = encode_driver_frames([(lap, f) for (_d, lap), f in actual.items()])
    assert blob is not None
    assert unsupported == []
    stored = decode_driver_frames(blob, None, Telemetry)
    for (driver, lap), frame in expected.items():
        read = session._adopt_telemetry_frame(stored[lap], driver)
        # The codec stores canonical blocks: values, dtypes and class, not the block order.
        assert type(read) is Telemetry
        assert_frame_equal(read, frame, check_exact=True, check_column_type=True)
        assert read.session is session
        assert read.driver == driver
