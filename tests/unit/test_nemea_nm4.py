"""Nemea NM4: the first lap read of a driver comes from its cached payload, not the driver's row."""

from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pytest

from tif1.cache import Cache, clear_lap_cache
from tif1.core_utils.helpers import _create_telemetry_df

GP = "Monaco%20Grand%20Prix"
KEY = (2026, GP, "Race")
DRIVERS = ("VER", "LEC", "NOR")
LAPS = (1, 2, 3, 4)
START_NS = 3_600_000_000_000
DATE_NS = pd.Timestamp("2026-05-24 13:00:00").value


def _clock(lap: int) -> tuple[int, int]:
    offset = (lap - 1) * 80_000_000_000
    return START_NS + offset, DATE_NS + offset


def _payload(driver: str, lap: int, n: int = 6) -> dict:
    base = DRIVERS.index(driver) * 100 + lap
    # A lap with no car ahead stores the channel as objects, the others as str.
    ahead = [None] * n if lap == 4 else [None, *["44"] * (n - 1)]
    return {
        "time": [0.1 * i for i in range(n)],
        "rpm": [10000.0 + base + i for i in range(n)],
        "speed": [200.0 + base + i for i in range(n)],
        "gear": [7, 7, 6, 6, 5, 5][:n],
        "throttle": [100.0] * n,
        "brake": [0] * n,
        "drs": [0] * n,
        "distance": [5.0 * i for i in range(n)],
        "driver_ahead": ahead,
        "x": [1.5 * i + base for i in range(n)],
    }


@pytest.fixture(params=[False, True], ids=["adopter-clock", "memo-clock"])
def warm(request, tmp_path, monkeypatch):
    """A loaded session whose cache holds the payloads and the driver rows."""
    from tif1 import core
    from tif1 import models as models_module

    clear_lap_cache()
    cache = Cache(cache_dir=tmp_path)
    frames = {}
    for driver in DRIVERS:
        for lap in LAPS:
            payload = _payload(driver, lap)
            cache.set_telemetry(*KEY, driver, lap, payload)
            frames[(driver, lap)] = _create_telemetry_df(
                payload, driver, lap, "pandas", clock=_clock(lap)
            )
    cache.set_telemetry_frames_batch(*KEY, [(d, lap, f) for (d, lap), f in frames.items()])
    refs = list(frames)
    cache.set_laps_frame(
        *KEY,
        pd.DataFrame(
            {
                "Driver": [d for d, _ in refs],
                "LapNumber": pd.array([lap for _, lap in refs], dtype="Int64"),
                "LapTime": pd.to_timedelta([80.0 + i for i in range(len(refs))], unit="s"),
                "LapStartTime": pd.to_timedelta([_clock(lap)[0] for _, lap in refs], unit="ns"),
                "LapStartDate": pd.to_datetime([_clock(lap)[1] for _, lap in refs], unit="ns"),
            }
        ),
    )
    cache.flush()
    monkeypatch.setattr(core, "get_cache", lambda: cache)
    monkeypatch.setattr(models_module, "get_cache", lambda: cache)
    session = core.Session(2026, "Monaco Grand Prix", "Race", True, "pandas")
    session._memo.has_session_data = True
    session._memo.lap_clock = session._loaded_lap_clock if request.param else None
    session._resolve_ultra_cold_mode = lambda *_a, **_k: False
    session._resolve_telemetry_ultra_cold_mode = lambda *_a, **_k: False
    reads: list[list[str]] = []
    real_read = cache.stream_telemetry_frame_rows

    def counted(year, gp, name, drivers, **kwargs):
        reads.append(sorted(drivers))
        return real_read(year, gp, name, drivers, **kwargs)

    monkeypatch.setattr(cache, "stream_telemetry_frame_rows", counted)
    session.load(weather=False, messages=False)
    yield session, cache, frames, reads
    cache.close()


def _tel(session, driver, lap):
    laps = session.laps.pick_drivers(driver)
    return laps[laps["LapNumber"] == lap].iloc[0].telemetry


def _same(tel, expected, session, driver):
    from tif1.models import Telemetry

    assert type(tel) is Telemetry
    assert tel.session is session
    assert tel.driver == driver
    assert type(tel.index) is type(expected.index)
    pd.testing.assert_frame_equal(pd.DataFrame(tel), pd.DataFrame(expected), check_exact=True)


def test_one_lap_per_driver_reads_no_row(warm):
    session, _cache, frames, reads = warm
    for driver, lap in (("VER", 3), ("LEC", 2), ("NOR", 4)):
        tel = _tel(session, driver, lap)
        _same(tel, frames[(driver, lap)], session, driver)
        assert _tel(session, driver, lap) is tel  # memoized
    assert reads == []
    assert set(session._memo._telemetry_dfs) == {("VER", 3), ("LEC", 2), ("NOR", 4)}


def test_payload_and_row_build_the_same_frame(warm):
    session, _cache, frames, _reads = warm
    memo = session._memo
    lone = {}
    for (driver, lap), source in list(memo._telemetry_sources.items()):
        if lap != 1:
            memo.single_lap_drivers.clear()
            lone[(driver, lap)] = memo._lone_lap_frame(source, (driver, lap))
    assert len(lone) == 9
    memo.single_lap_drivers.update(DRIVERS)
    for (driver, lap), frame in lone.items():
        row = memo.get("telemetry_df", (driver, lap))
        assert row is not frame
        _same(frame, row, session, driver)
        assert [type(frame[c].array) for c in frame] == [type(row[c].array) for c in row]
        _same(frame, frames[(driver, lap)], session, driver)


def test_second_lap_of_a_driver_reads_its_row(warm):
    session, _cache, frames, reads = warm
    _tel(session, "VER", 3)
    assert reads == []
    _same(_tel(session, "VER", 2), frames[("VER", 2)], session, "VER")
    assert reads == [["VER"]]
    _same(_tel(session, "VER", 4), frames[("VER", 4)], session, "VER")
    assert reads == [["VER"]]


def test_the_first_stored_lap_reads_the_row(warm):
    """A loop over a driver's laps starts there: it keeps the row read alone."""
    session, cache, frames, reads = warm
    payload_reads = []
    real = cache.get_telemetry
    cache.get_telemetry = lambda *args: payload_reads.append(args) or real(*args)
    for lap in LAPS:
        _same(_tel(session, "LEC", lap), frames[("LEC", lap)], session, "LEC")
    assert reads == [["LEC"]]
    assert payload_reads == []


def test_no_lone_lap_once_a_row_was_read(warm):
    """A loop over many drivers' laps pays one payload at most, then the batch."""
    session, _cache, frames, reads = warm
    for driver in DRIVERS:
        for lap in (2, 3):
            _same(_tel(session, driver, lap), frames[(driver, lap)], session, driver)
    assert sorted(driver for batch in reads for driver in batch) == sorted(DRIVERS)
    assert session._memo.single_lap_drivers == {"VER"}


@pytest.mark.parametrize("stored", [None, "{}", '{"dataKey": "x"}'])
def test_without_a_usable_payload_the_row_answers(warm, stored):
    session, cache, frames, reads = warm
    if stored is None:
        cache.conn.execute("DELETE FROM telemetry_cache")
    else:
        cache.conn.execute("UPDATE telemetry_cache SET data = ?", (stored,))
    cache.conn.commit()
    cache._memory_telemetry_cache.clear()
    cache._parsed_telemetry_cache.clear()
    _same(_tel(session, "VER", 3), frames[("VER", 3)], session, "VER")
    assert reads == [["VER"]]


@pytest.mark.parametrize("damage", ["no speed", "short speed"])
def test_an_incomplete_payload_leaves_the_lap_to_the_row(warm, damage):
    session, cache, frames, reads = warm
    payload = _payload("VER", 3)
    if damage == "no speed":
        del payload["speed"]
    else:
        payload["speed"] = payload["speed"][:2]
    cache.conn.execute("UPDATE telemetry_cache SET data = ?", (json.dumps(payload),))
    cache.conn.commit()
    cache._memory_telemetry_cache.clear()
    cache._parsed_telemetry_cache.clear()
    _same(_tel(session, "VER", 3), frames[("VER", 3)], session, "VER")
    assert reads == [["VER"]]


def test_without_a_known_clock_the_row_answers(warm):
    session, _cache, frames, reads = warm
    session._lap_start_lookup = lambda _driver: None
    if session._memo.lap_clock is not None:  # the loaded table, not in the process' lap cache
        clear_lap_cache()
    _same(_tel(session, "VER", 3), frames[("VER", 3)], session, "VER")
    assert reads == [["VER"]]


@pytest.mark.parametrize("native", [False, True], ids=["lists", "arrays"])
def test_editing_the_frame_leaves_the_cached_payload_alone(warm, native):
    session, cache, frames, _reads = warm
    payload = _payload("NOR", 3)
    if native:  # the native decoder's arrays: int64 channels are wrapped without a copy
        payload = {
            name: values
            if name == "driver_ahead"
            else np.asarray(
                values, dtype="int64" if name in {"gear", "drs", "brake"} else "float64"
            )
            for name, values in payload.items()
        }
    before = json.dumps({k: list(map(str, v)) for k, v in payload.items()})
    cache._parsed_telemetry_cache.set((*KEY, "NOR", 3), payload)
    tel = _tel(session, "NOR", 3)
    _same(tel, frames[("NOR", 3)], session, "NOR")
    for column in ("nGear", "DRS", "Speed", "X", "Throttle"):
        tel.iloc[:, tel.columns.get_loc(column)] = 1
        tel.loc[0, column] = 2
    assert before == json.dumps({k: list(map(str, v)) for k, v in payload.items()})


def test_a_session_sets_the_clock_of_its_memo() -> None:
    """Without it the clock columns are inserted into the finished frame, ~1 ms per lap."""
    from tif1 import core

    session = core.Session(2025, "Bahrain Grand Prix", "Race", lib="pandas")
    assert session._memo.lap_clock == session._loaded_lap_clock


@pytest.mark.parametrize("warm", [True], indirect=True)
def test_an_edited_laps_table_does_not_move_the_clock(warm):
    """The stored rows hold the clock of the loaded table, and a lone lap must agree with them."""
    session, _cache, frames, reads = warm
    session.laps["LapStartTime"] = session.laps["LapStartTime"].dt.total_seconds() / 60
    session.laps["LapStartDate"] = session.laps["LapStartDate"].astype(str)
    _same(_tel(session, "VER", 3), frames[("VER", 3)], session, "VER")
    assert reads == []


@pytest.mark.parametrize("channel", ["gear", "drs", "speed"])
def test_a_frame_owns_its_integer_channels(channel):
    """The next session's lone lap is built from the same parsed payload."""
    payload = {**_payload("VER", 3)}
    payload[channel] = np.arange(1, len(payload["time"]) + 1, dtype=np.int64)
    before = payload[channel].copy()
    frame = _create_telemetry_df(payload, "VER", 3, "pandas", clock=_clock(3))
    column = {"gear": "nGear", "drs": "DRS", "speed": "Speed"}[channel]
    frame.loc[:, column] = 0
    values = frame[column].array
    getattr(values, "_data", np.asarray(values))[:] = 0
    np.testing.assert_array_equal(payload[channel], before)
