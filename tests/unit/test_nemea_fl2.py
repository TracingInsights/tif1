"""A polars driver's joined laps come from the stored row (Nemea FL2).

``session.car_data[d]`` and a driver's ``laps.telemetry`` on a cached session
without ``load()`` are built on the driver's whole tier row, and a loop over the
drivers reads the next rows in worker threads. The answer must be that of the
lap-by-lap path (``plain`` sessions here), whatever the script did before.
Nothing here reaches the network.
"""

from __future__ import annotations

import datetime as dt
import os
import subprocess
import sys
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import polars as pl
import pytest

import tif1.cache as cache_mod
from tif1 import core
from tif1.cache import _POLARS_IPC_TABLE, Cache, PolarsRowSource
from tif1.models_polars import PolarsLaps, PolarsTelemetry, _join_stored_laps

GP = "Monaco%20Grand%20Prix"
DRIVERS = ("VER", "LEC", "HAM", "NOR", "PIA", "RUS", "ALO", "GAS", "TSU")
LAPS = (1, 2, 3, 4)
_START = dt.datetime(2026, 6, 7, 15)  # noqa: DTZ001 - naive, as the session clock


def _payload(driver: str, lap: int) -> dict[str, list[Any]]:
    """A lap of 100 s; its last sample is the next lap's first, except after lap 2."""
    n = 5 + lap
    base = 100.0 * DRIVERS.index(driver) + lap
    return {
        "time": [0.25 * i for i in range(n - 1)] + [99.5 if lap == 2 else 100.0],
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


def _table(drivers: tuple[str, ...] = DRIVERS) -> pl.DataFrame:
    refs = [(driver, lap) for driver in drivers for lap in LAPS]
    return pl.DataFrame(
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


def _session(laps: pl.DataFrame | None = None, *, plain: bool = False) -> core.Session:
    session = core.Session(2026, "Monaco Grand Prix", "Race", True, "polars", ergast=False)
    session._memo.has_session_data = True
    session._drivers = [{"dn": str(i + 1), "driver": code} for i, code in enumerate(DRIVERS)]
    session._laps = PolarsLaps._from_frame(_table() if laps is None else laps, session)
    if plain:
        session._polars_driver_row = lambda *_args: None  # type: ignore[method-assign]
    return session


@pytest.fixture
def cache(tmp_path, monkeypatch) -> Iterator[Cache]:
    """A cache with the payload and the IPC row of every lap, read as if pyarrow were absent."""
    monkeypatch.setattr(cache_mod, "_ipc_reader_prefers_arrow", lambda: False)
    monkeypatch.setattr(cache_mod.os, "cpu_count", lambda: 4)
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
    cache.conn.commit()
    try:
        yield cache
    finally:
        cache.close()


@pytest.fixture
def reads(cache, monkeypatch) -> list[list[str]]:
    """The drivers of every read of whole rows."""
    seen: list[list[str]] = []
    read = cache.get_polars_rows

    def spy(year, gp, session_name, drivers):
        seen.append(list(drivers))
        return read(year, gp, session_name, drivers)

    monkeypatch.setattr(cache, "get_polars_rows", spy)
    return seen


def _same(got: Any, want: Any, session: Any = None) -> None:
    assert type(got) is type(want) is PolarsTelemetry
    assert got.driver == want.driver
    assert got.schema == want.schema
    assert [c.chunk_lengths() for c in got.get_columns()] == [
        c.chunk_lengths() for c in want.get_columns()
    ]
    assert got.equals(want)
    if session is not None:
        assert got.session is session


def _telemetry(session: core.Session, driver: str) -> PolarsTelemetry:
    return session.laps.pick_driver(driver).telemetry


def test_a_loop_reads_three_rows_alone_then_four_then_the_rest(reads):
    session, plain = _session(), _session(plain=True)
    for number in session.drivers:
        _same(session.car_data[number], plain.car_data[number], session)
    assert reads == [["VER"], ["LEC"], ["HAM"], ["NOR", "PIA", "RUS", "ALO"], ["GAS", "TSU"]]
    frame = session.car_data["VER"]
    assert frame["Time"].equals(frame["SessionTime"])
    assert frame.height == sum(5 + lap for lap in LAPS) - 2  # lap 2 repeats no sample


def test_a_loop_over_the_laps_reads_ahead_too_and_other_orders_do_not(reads):
    order = ("TSU", "GAS", *DRIVERS[:-2])
    session = _session(_table(order))
    for driver in order:
        _telemetry(session, driver)
    assert [len(drivers) for drivers in reads] == [1, 1, 1, 4, 2]
    reads.clear()
    session = _session()
    for driver in reversed(DRIVERS):
        _telemetry(session, driver)
    assert [len(drivers) for drivers in reads] == [1] * len(DRIVERS)


def test_a_loop_over_session_drivers_that_is_not_the_laps_order(reads):
    """Only the classification order matches: laps by code, drivers by result."""
    table = _table(tuple(sorted(DRIVERS)))
    session, plain = _session(table), _session(table, plain=True)
    numbers = ("33", "16", "44", "4", "81", "63", "14", "10", "22")
    for s in (session, plain):
        s._drivers = [
            {"dn": number, "driver": code} for number, code in zip(numbers, DRIVERS, strict=True)
        ]
    assert session.drivers == list(numbers)
    assert session.laps["Driver"][0] == "ALO"
    for number in session.drivers:
        _same(session.car_data[number], plain.car_data[number], session)
    assert [len(drivers) for drivers in reads] == [1, 1, 1, 4, 2]


@pytest.mark.parametrize("asked", [("PIA",), DRIVERS])
def test_a_lap_without_telemetry_costs_no_second_read_of_the_row(cache, monkeypatch, asked):
    decoded = []
    read = cache_mod._polars_ipc_stream_frame
    monkeypatch.setattr(
        cache_mod, "_polars_ipc_stream_frame", lambda body: decoded.append(1) or read(body)
    )
    monkeypatch.setattr(core.Session, "_all_known_missing", lambda *_args: True)
    monkeypatch.setattr(core.Session, "_get_telemetry_df_for_ref", lambda *_args, **_kwargs: None)
    extra = _table(("PIA",)).head(1).with_columns(pl.lit(9, pl.Int64).alias("LapNumber"))
    table = pl.concat([_table(), extra])
    counts, frames = [], []
    for plain in (False, True):
        decoded.clear()
        session = _session(table, plain=plain)
        frames.append([_telemetry(session, driver) for driver in asked])
        counts.append(len(decoded))
    assert counts == [len(asked), len(asked)]
    for got, want in zip(*frames, strict=True):
        _same(got, want)


def test_repeated_requests_read_nothing_and_give_the_same(reads):
    session, plain = _session(), _session(plain=True)
    for _ in range(3):
        _same(_telemetry(session, "HAM"), _telemetry(plain, "HAM"), session)
    _same(session.car_data["HAM"], plain.car_data["HAM"])
    assert reads == [["HAM"]]


@pytest.mark.parametrize(
    "change",
    [
        lambda laps: laps.filter(pl.col("LapNumber") != 2),
        lambda laps: laps.reverse(),
        lambda laps: pl.concat([laps, laps.head(2)]),
        lambda laps: laps.with_columns(pl.col("LapStartTime") + pl.duration(milliseconds=250)),
        lambda laps: laps.with_columns(pl.lit(None, pl.Duration("ns")).alias("LapStartTime")),
        lambda laps: laps.drop("LapStartTime"),
        lambda laps: laps.filter(pl.col("LapNumber") == 1),
    ],
)
def test_edited_laps_give_the_answer_of_the_plain_path(cache, change):
    session, plain = _session(change(_table())), _session(change(_table()), plain=True)
    for driver in DRIVERS:
        _same(session.car_data[driver], plain.car_data[driver])
        _same(_telemetry(session, driver), _telemetry(plain, driver))


def test_a_driver_of_the_plain_path_leaves_the_other_rows_whole(cache):
    """A driver whose laps are not those of its row does not cut the rows read ahead."""
    table = _table().filter((pl.col("Driver") != "NOR") | (pl.col("LapNumber") != 2))
    session, plain = _session(table), _session(table, plain=True)
    for number in session.drivers[:4]:
        _same(session.car_data[number], plain.car_data[number])
    memo = session._memo
    assert memo.untouched_source("NOR") is None
    assert memo.untouched_source("PIA") is not None
    for number in session.drivers[4:]:
        _same(session.car_data[number], plain.car_data[number])


def test_edits_of_a_returned_frame_stay_in_it(cache):
    session, plain = _session(), _session(plain=True)
    want = _telemetry(plain, "VER").clone()
    for frame in (session.car_data["VER"], _telemetry(session, "VER")):
        frame[0, "Speed"] = -1.0
        frame[7, "nGear"] = 0
        frame.get_column("RPM").to_numpy(writable=True)[:] = 0.0
        array = frame.get_column("Distance").to_numpy()
        if array.flags.writeable:
            array[:] = 0.0
        frame.replace_column(
            0, frame.get_column(frame.columns[0]).clear().extend_constant(None, frame.height)
        )
    _same(_telemetry(session, "VER"), want)
    laps = session.laps.pick_driver("VER")
    for lap in LAPS:
        single = laps.pick_laps(lap).telemetry
        _same(single, plain.laps.pick_driver("VER").pick_laps(lap).telemetry)


def test_a_lap_frame_the_script_holds_answers_as_before(cache):
    """A lap frame is the session's own object: its edit shows in later joins, on both paths."""
    results = []
    for session in (_session(), _session(plain=True)):
        _telemetry(session, "LEC")
        lap = session.laps.pick_driver("LEC").pick_laps(2).telemetry
        held = session._memo.get("telemetry_df", ("LEC", 3))
        lap[1, "Speed"] = -5.0
        held[2, "Speed"] = -7.0
        results.append((_telemetry(session, "LEC"), session.car_data["LEC"]))
    for got, want in zip(*results, strict=True):
        _same(got, want)


def test_every_lap_frame_after_a_loop(cache):
    session, plain = _session(), _session(plain=True)
    for number in session.drivers[:4]:
        _same(session.car_data[number], plain.car_data[number])
    got, want = session.fetch_all_laps_telemetry(), plain.fetch_all_laps_telemetry()
    assert list(got) == list(want)
    for ref, frame in got.items():
        _same(frame, want[ref], session)


@pytest.mark.parametrize("damage", ["blob", "spans", "gone"])
def test_a_damaged_or_missing_row_costs_only_its_driver_the_row(cache, damage):
    where = "WHERE driver = 'NOR'"
    if damage == "gone":
        cache.conn.execute(f"DELETE FROM {_POLARS_IPC_TABLE} {where}")
    elif damage == "blob":
        cache.conn.execute(f"UPDATE {_POLARS_IPC_TABLE} SET frame = substr(frame, 1, 900) {where}")
    else:
        cache.conn.execute(f"UPDATE {_POLARS_IPC_TABLE} SET laps = '[[1, 3], [2, 4]]' {where}")
    cache.conn.commit()
    session, plain = _session(), _session(plain=True)
    for number in session.drivers:
        _same(session.car_data[number], plain.car_data[number])
    assert session._memo.driver_source("NOR") is None
    assert session._memo.driver_source("PIA") is not None


def test_rows_not_yet_committed_are_read(cache):
    session, plain = _session(), _session(plain=True)
    cache.conn.execute(f"UPDATE {_POLARS_IPC_TABLE} SET rowid = rowid + 100")
    for number in session.drivers:
        _same(session.car_data[number], plain.car_data[number])
    cache.conn.commit()


def test_threads_and_a_loaded_session_give_the_same(cache):
    plain = _session(plain=True)
    session = _session()
    with ThreadPoolExecutor(5) as pool:
        frames = list(pool.map(lambda n: session.car_data[n], session.drivers))
    for number, frame in zip(session.drivers, frames, strict=True):
        _same(frame, plain.car_data[number], session)
    loaded = _session().load(weather=False, messages=False)
    for number in loaded.drivers:
        _same(loaded.car_data[number], plain.car_data[number], loaded)


def test_a_forked_child_reads_on_its_own(cache, monkeypatch):
    """The parent's reader connections are not used there: no whole rows, the plain path."""
    session = _session()
    _ = session.car_data["VER"]
    monkeypatch.setattr(cache_mod.os, "getpid", lambda: -1)
    assert cache.get_polars_rows(2026, GP, "Race", ["LEC"]) == {}
    plain = _session(plain=True)
    _same(session.car_data["LEC"], plain.car_data["LEC"])


def test_clearing_the_memo_forgets_the_rows(reads):
    session = _session()
    for number in session.drivers[:4]:
        _ = session.car_data[number]
    assert session._memo.driver_source("PIA") is not None
    session._memo.clear()
    assert session._memo.driver_source("NOR") is None
    _telemetry(session, "NOR")
    assert reads[-1] == ["NOR"]


def test_the_join_refuses_what_it_cannot_prove():
    clock = pl.Series("SessionTime", [0, 1, 2, 2, 3, 4], dtype=pl.Int64).cast(pl.Duration("ns"))
    frame = pl.DataFrame({"SessionTime": clock, "Time": clock, "LapNumber": [1, 1, 1, 2, 2, 2]})

    def join(frame: pl.DataFrame, spans: list[tuple[int, int]]) -> Any:
        return _join_stored_laps(frame, spans, 0, session_clock=False)

    good = join(frame, [(1, 3), (2, 3)])
    assert good["SessionTime"].cast(pl.Int64).to_list() == [0, 1, 2, 3, 4]
    assert join(frame, [(1, 6)]) is None  # one lap keeps its own clock
    assert join(frame, [(1, 2), (2, 4)]) is None  # not where the lap number changes
    assert join(frame, [(1, 1), (3, 2), (2, 3)]) is None
    assert join(frame.reverse(), [(2, 3), (1, 3)]) is None  # the clock runs back
    assert join(frame.drop("Time"), [(1, 3), (2, 3)]) is None
    nulls = frame.with_columns(pl.Series("LapNumber", [1, 1, None, 2, 2, 2]))
    assert join(nulls, [(1, 3), (2, 3)]) is None
    for spans in ([(1, 3), (2, 2)], [(1, 3), (1, 3)]):
        with pytest.raises(ValueError, match="spans"):
            PolarsRowSource("VER", spans, frame)


def test_the_loop_imports_neither_numpy_nor_pandas(cache, tmp_path):
    code = (
        "import sys, tif1.core as core\n"
        "from tif1.models_polars import PolarsLaps\n"
        "import polars as pl, datetime as dt\n"
        "s = core.Session(2026, 'Monaco Grand Prix', 'Race', True, 'polars', ergast=False)\n"
        "s._memo.has_session_data = True\n"
        f"codes = {DRIVERS!r}\n"
        "refs = [(d, n) for d in codes for n in (1, 2, 3, 4)]\n"
        "s._drivers = [{'dn': str(i + 1), 'driver': c} for i, c in enumerate(codes)]\n"
        "s._laps = PolarsLaps._from_frame(pl.DataFrame({'Driver': [d for d, _ in refs],"
        " 'LapNumber': [n for _, n in refs]}), s)\n"
        "rows = sum(s.car_data[n].height for n in s.drivers)\n"
        "held = sum(s._memo.driver_source(c) is not None for c in codes)\n"
        "print(rows, held, [m for m in ('numpy', 'pandas', 'pyarrow') if m in sys.modules])\n"
    )
    env = {**os.environ, "TIF1_CACHE_DIR": str(tmp_path), "TIF1_OFFLINE_MODE": "true"}
    done = subprocess.run(
        [sys.executable, "-c", code], env=env, capture_output=True, text=True, check=False
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == f"{len(DRIVERS) * (sum(5 + n for n in LAPS) - 2)} 9 []"
