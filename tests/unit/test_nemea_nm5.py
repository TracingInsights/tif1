"""A driver's first lone lap after a warm polars ``load()`` (Nemea NM5).

``lap.telemetry`` of a lap taken on its own builds that lap from its cached
payload instead of reading the driver's whole IPC row; the driver's next lap
reads the row. ``iterlaps()`` loops over a driver's laps, laps without a cached
payload, cold sessions and other readers keep the lazy waves. Nothing here
reaches the network.
"""

from __future__ import annotations

import datetime as dt
import sys
from collections.abc import Iterator
from typing import Any

import polars as pl
import pytest

from tif1 import core
from tif1.cache import Cache
from tif1.models_polars import PolarsLaps, PolarsTelemetry

GP = "Monaco%20Grand%20Prix"
DRIVERS = ("VER", "LEC", "HAM", "NOR")
LAPS = (1, 2, 3)
_START = dt.datetime(2026, 6, 7, 15)  # noqa: DTZ001 - naive, as the session clock


def _payload(driver: str, lap: int) -> dict[str, list[Any]]:
    n = 5 + lap
    base = 100.0 * DRIVERS.index(driver) + lap
    return {
        "time": [0.25 * i for i in range(n)],
        "speed": [base + i for i in range(n)],
        "rpm": [10000.0 + i for i in range(n)],
        "gear": [1 + i % 8 for i in range(n)],
        "throttle": [float(10 * i) for i in range(n)],
        "brake": [i % 2 for i in range(n)],
        "drs": [0] * n,
        "distance": [12.5 * i for i in range(n)],
        "x": [1.5 * i for i in range(n)],
        "y": [None if i == 2 else 2.5 * i for i in range(n)],
        "z": [0.5] * n,
        "DriverAhead": [None if i < 2 else "4" for i in range(n)],
    }


def _session(**kwargs: Any) -> core.Session:
    session = core.Session(2026, "Monaco Grand Prix", "Race", True, "polars", **kwargs)
    session._memo.has_session_data = True
    refs = [(driver, lap) for driver in DRIVERS for lap in LAPS]
    session._laps = pl.DataFrame(
        {
            "Driver": [driver for driver, _ in refs],
            "LapNumber": [lap for _, lap in refs],
            "LapTime": [dt.timedelta(seconds=90 - lap) for _, lap in refs],
            "LapStartTime": [dt.timedelta(seconds=100 * lap) for _, lap in refs],
            "LapStartDate": [_START + dt.timedelta(seconds=100 * lap) for _, lap in refs],
        },
        schema_overrides={
            "LapTime": pl.Duration("ns"),
            "LapStartTime": pl.Duration("ns"),
            "LapStartDate": pl.Datetime("ns"),
        },
    )
    return session


@pytest.fixture
def cache(tmp_path, monkeypatch) -> Iterator[Cache]:
    """A cache with the payload and the IPC frame tier of every lap."""
    cache = Cache(cache_dir=tmp_path)
    monkeypatch.setattr(core, "get_cache", lambda: cache)
    builder = _session()
    rows = []
    for driver in DRIVERS:
        for lap in LAPS:
            cache.set_telemetry(2026, GP, "Race", driver, lap, _payload(driver, lap))
            frame = builder._cached_payload_telemetry_df(driver, lap)
            rows.append((driver, lap, pl.DataFrame(frame.get_columns())))
    assert cache.set_telemetry_frames_batch(2026, GP, "Race", rows, lib="polars") == len(rows)
    # As the first read of ``session.laps`` leaves it: the table a lone lap checks its clock with.
    loaded = core.get_backend_lap_cache("polars")
    loaded.set(f"2026_{GP}_Race_laps", builder._laps.clone())
    try:
        yield cache
    finally:
        core.clear_lap_cache()
        cache.close()


@pytest.fixture
def reads(cache, monkeypatch) -> list[list[str]]:
    """The drivers of every frame-tier read, one list per read."""
    seen: list[list[str]] = []
    read = cache.get_telemetry_frames_batch

    def spy(year, gp, session_name, refs, **kwargs):
        seen.append(sorted({driver for driver, _ in refs}))
        return read(year, gp, session_name, refs, **kwargs)

    monkeypatch.setattr(cache, "get_telemetry_frames_batch", spy)
    return seen


def _loaded() -> core.Session:
    session = _session().load(weather=False, messages=False)
    assert set(session._lazy_telemetry_refs) == set(DRIVERS)
    return session


def _laps(session: core.Session, *drivers: str) -> PolarsLaps:
    frame = session._laps
    if drivers:
        frame = frame.filter(pl.col("Driver").is_in(drivers))
    return PolarsLaps._from_frame(frame, session)


def _lap(session: core.Session, driver: str, lap: int) -> Any:
    return _laps(session, driver).pick_laps(lap).pick_fastest()


def _tier_frame(driver: str, lap: int) -> Any:
    """The lap as the driver's IPC row serves it."""
    session = _loaded()
    session._ensure_lazy_telemetry([(driver, lap)])
    return session._get_telemetry_df_for_ref(driver, lap, ultra_cold=False)


def _assert_same(got: Any, want: Any) -> None:
    assert type(got) is type(want) is PolarsTelemetry
    assert got.driver == want.driver
    assert got.schema == want.schema
    assert list(got.columns) == list(want.columns)
    assert got.equals(want)


def test_the_fastest_lap_of_every_driver_reads_no_row(reads):
    session = _loaded()
    frames = {}
    for driver in DRIVERS:
        lap = _laps(session, driver).pick_fastest()
        frames[driver] = lap.get_car_data()
        assert frames[driver].session is session
        assert lap.telemetry is frames[driver]  # memoized
    assert reads == []
    assert set(session._lazy_telemetry_refs) == set(DRIVERS)  # their other laps stay pending
    for driver, frame in frames.items():
        _assert_same(frame, _tier_frame(driver, 3))


def test_the_second_lap_of_a_driver_reads_its_row(reads):
    session = _loaded()
    first = _lap(session, "VER", 2).telemetry
    assert reads == []
    second = _lap(session, "VER", 3).telemetry
    assert reads == [["VER"]]
    assert "VER" not in session._lazy_telemetry_refs
    assert _lap(session, "VER", 2).telemetry is first
    assert _lap(session, "VER", 1).telemetry.height == 6
    assert reads == [["VER"]]
    _assert_same(second, _tier_frame("VER", 3))


@pytest.mark.parametrize(
    ("touched", "second_read"),
    [(DRIVERS[:2], ["VER"]), (DRIVERS[:3], sorted(DRIVERS))],
)
def test_a_second_lap_after_three_drivers_reads_every_row(reads, touched, second_read):
    session = _loaded()
    for driver in touched:
        _ = _lap(session, driver, 1).telemetry
    assert reads == []
    _ = _lap(session, "VER", 2).telemetry
    assert reads == [second_read]


def test_a_dropped_clock_column_leaves_the_lap_to_the_stored_row(reads):
    """The lap built from its payload had no ``Date`` and ``SessionTime`` then."""
    expected = _lap(_loaded(), "NOR", 3).telemetry
    session = _loaded()
    lap = _lap(session, "NOR", 3)
    session.laps.drop_in_place("LapStartTime")
    reads.clear()
    telemetry = lap.telemetry
    assert telemetry.columns == expected.columns
    assert telemetry["SessionTime"].to_list() == expected["SessionTime"].to_list()
    assert reads == [["NOR"]]


def test_an_edited_clock_leaves_the_lap_to_the_stored_row(reads):
    """The lap built from its payload took the clock of the edited table."""
    expected = _lap(_loaded(), "NOR", 3).telemetry["SessionTime"].to_list()
    session = _loaded()
    laps = session.laps
    later = laps["LapStartTime"] + dt.timedelta(seconds=10)
    laps.replace_column(laps.get_column_index("LapStartTime"), later)
    reads.clear()
    assert _lap(session, "NOR", 3).telemetry["SessionTime"].to_list() == expected
    assert reads == [["NOR"]]


def test_laps_read_before_a_load_do_not_count_after_it(reads):
    """They counted as a loop: with telemetry missing in the cache a lap downloaded the race."""
    session = _loaded()
    for driver in DRIVERS[:3]:
        _ = _lap(session, driver, 1).telemetry
    session.load(weather=False, messages=False)
    _ = _lap(session, "VER", 2).telemetry
    assert reads == [["VER"]]


def test_fetch_all_after_lone_laps_returns_every_lap_in_order(reads):
    session = _loaded()
    lone = _lap(session, "HAM", 2).telemetry
    frames = session.fetch_all_laps_telemetry()
    assert list(frames) == [(driver, lap) for driver in DRIVERS for lap in LAPS]
    assert frames["HAM", 2].equals(lone)


def test_a_walk_over_every_lap_keeps_its_single_read(reads):
    session = _loaded()
    frames = [lap.telemetry for _, lap in _laps(session).iterlaps()]
    assert reads == [sorted(DRIVERS)]
    assert len(frames) == len(DRIVERS) * len(LAPS)


def test_a_walk_after_a_lone_lap_still_reads_the_rest_at_once(reads):
    session = _loaded()
    _ = _lap(session, "VER", 1).telemetry
    for _, lap in _laps(session).iterlaps():
        _ = lap.telemetry
    assert reads == [sorted(DRIVERS)]


def test_a_walk_with_one_lap_per_driver_reads_no_row(reads):
    session = _loaded()
    fastest = PolarsLaps._from_frame(session._laps.filter(pl.col("LapNumber") == 3), session)
    for _ in range(2):
        frames = [lap.telemetry for _, lap in fastest.iterlaps()]
        assert [frame.driver for frame in frames] == list(DRIVERS)
    assert reads == []


def test_a_lap_without_a_cached_payload_reads_the_row(cache, reads):
    with cache._sqlite_lock:
        cache.conn.execute("DELETE FROM telemetry_cache WHERE driver = 'LEC'")
    for tier in (cache._memory_telemetry_cache, cache._parsed_telemetry_cache):
        tier.clear()
    session = _loaded()
    frame = _lap(session, "LEC", 2).telemetry
    assert reads == [["LEC"]]
    _assert_same(frame, _tier_frame("LEC", 2))


def test_an_unreadable_payload_leaves_the_lap_to_the_row(reads, monkeypatch):
    session = _loaded()

    def broken(*_args):
        raise ValueError("corrupt payload")

    monkeypatch.setattr(session, "_cached_payload_telemetry_df", broken)
    assert _lap(session, "VER", 1).telemetry.height == 6
    assert reads == [["VER"]]


def test_a_session_the_cache_does_not_serve_keeps_its_waves(reads, monkeypatch):
    session = _loaded()
    monkeypatch.setattr(session, "_lazy_telemetry_from_cache", lambda: False)
    asked: list[Any] = []
    monkeypatch.setattr(session, "_cached_payload_telemetry_df", lambda *ref: asked.append(ref))
    monkeypatch.setattr(session, "_ensure_lazy_telemetry", asked.append)
    monkeypatch.setattr(session, "_get_telemetry_payload_for_ref", lambda *_a, **_k: None)
    session._memo.single_lap_drivers.update(DRIVERS)
    _ = _lap(session, "VER", 1).telemetry
    assert asked == [(("VER", 1),)]


@pytest.mark.parametrize("hidden", [True, False])
def test_the_lone_lap_is_the_same_with_and_without_numpy(reads, monkeypatch, hidden):
    want = _tier_frame("NOR", 1)
    session = _loaded()
    core.get_cache()._parsed_telemetry_cache.clear()
    before = len(reads)
    if hidden:
        monkeypatch.setitem(sys.modules, "numpy", None)
    got = _lap(session, "NOR", 1).telemetry
    monkeypatch.undo()
    assert len(reads) == before
    _assert_same(got, want)
