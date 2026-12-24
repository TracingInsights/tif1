"""Nemea NM3: a driver's repeated ``Laps.telemetry`` gathers from a held row, in frames of its own."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pandas as pd
import pytest
from pandas.testing import assert_frame_equal

from tif1 import core, models
from tif1.cache import Cache, clear_lap_cache
from tif1.core_utils.helpers import _create_telemetry_df

GP = "Monaco%20Grand%20Prix"
ROWS = 6
STEP_S = 0.5
START_NS = 395 * 10**9
DATE_NS = pd.Timestamp("2026-06-07 15:01:35").value
DRIVERS = ("VER", "LEC", "NOR")


def _lap_frame(driver: str, lap: int, *, clock: bool = True) -> pd.DataFrame:
    """A lap whose first sample repeats the last one of the lap before."""
    base = DRIVERS.index(driver) * 1000 + lap * 100
    ahead: Any = [None] * ROWS if (driver, lap) == ("LEC", 2) else ["16"] * ROWS
    payload = {
        "time": [STEP_S * i for i in range(ROWS)],
        "rpm": [10000.0 + base + i for i in range(ROWS)],
        "speed": [200.0 + base + i for i in range(ROWS)],
        "gear": [7] * ROWS,
        "throttle": [99.5] * ROWS,
        "brake": [False] * ROWS,
        "drs": [0] * ROWS,
        "distance": [14.0 * i for i in range(ROWS)],
        "rel_distance": [i / (ROWS - 1) for i in range(ROWS)],
        "DriverAhead": ahead,
        "DistanceToDriverAhead": [12.5] * ROWS,
        "x": [float(i) for i in range(ROWS)],
        "y": [1.0] * ROWS,
        "z": [2.0] * ROWS,
    }
    offset = int((lap - 1) * (ROWS - 1) * STEP_S * 1e9)
    clocks = (START_NS + offset, DATE_NS + offset) if clock else None
    frame = _create_telemetry_df(payload, driver, lap, "pandas", clock=clocks)
    assert frame is not None
    return frame


@pytest.fixture
def warm(tmp_path, monkeypatch):
    """A session whose laps and telemetry frames are in the frame tier; ``reads`` logs throwaway reads."""
    clear_lap_cache()
    cache = Cache(cache_dir=tmp_path)
    cache.set_telemetry_frames_batch(
        2026, GP, "Race", [(d, lap, _lap_frame(d, lap)) for d in DRIVERS for lap in (1, 2, 3)]
    )
    lap_s = (ROWS - 1) * STEP_S
    cache.set_laps_frame(
        2026,
        GP,
        "Race",
        pd.DataFrame(
            {
                "Driver": [d for d in DRIVERS for _ in range(3)],
                "LapNumber": pd.array([1, 2, 3] * 3, dtype="Int64"),
                "LapTime": pd.to_timedelta([lap_s] * 9, unit="s"),
                "LapStartTime": pd.to_timedelta(
                    [START_NS + int(i * lap_s * 1e9) for _ in DRIVERS for i in range(3)], unit="ns"
                ),
            }
        ),
    )
    assert cache.conn is not None
    cache.conn.commit()
    reads: list[tuple[str, list[int]]] = []
    merged_read = cache.get_driver_merged_frame

    def spy(year, gp, name, driver, laps, *args, **kwargs):
        reads.append((driver, list(laps)))
        return merged_read(year, gp, name, driver, laps, *args, **kwargs)

    monkeypatch.setattr(cache, "get_driver_merged_frame", spy)
    monkeypatch.setattr(core, "get_cache", lambda: cache)
    monkeypatch.setattr(models, "get_cache", lambda: cache)

    def new_session() -> Any:
        session = core.Session(2026, "Monaco Grand Prix", "Race", True, "pandas")
        session._memo.has_session_data = True
        session._drivers = [{"driver": d, "dn": str(i + 1)} for i, d in enumerate(DRIVERS)]
        off: Any = lambda *_a, **_k: False  # noqa: E731
        session._resolve_ultra_cold_mode = off
        session._resolve_telemetry_ultra_cold_mode = off
        session.load(weather=False, messages=False)
        return session

    yield SimpleNamespace(session=new_session(), new_session=new_session, reads=reads)
    cache.close()


def _same(left: Any, right: Any) -> None:
    assert type(left) is type(right)
    assert_frame_equal(left, right, check_exact=True, check_column_type=True)
    assert type(left.index) is type(right.index)
    assert left.attrs == right.attrs
    assert left.driver == right.driver
    layout = [
        [(b.dtype, b.mgr_locs.as_array.tolist()) for b in f._mgr.blocks] for f in (left, right)
    ]
    assert layout[0] == layout[1]


def _fresh(warm: Any, driver: str = "VER") -> Any:
    """The driver's telemetry from a session that has kept nothing."""
    return warm.new_session().laps.pick_drivers(driver).telemetry


@pytest.mark.parametrize("driver", DRIVERS)  # LEC's laps span two row layouts
def test_a_driver_asked_for_again_is_gathered_from_a_held_row(warm, driver, monkeypatch):
    session = warm.session
    source = session._memo.driver_source(driver)
    first = session.laps.pick_drivers(driver).telemetry
    assert warm.reads == [(driver, [1, 2, 3])]
    assert not source.decodable  # one request leaves the lazy row unread
    second = session.laps.pick_drivers(driver).telemetry
    assert source.decodable

    def forbidden(*_args, **_kwargs):
        raise AssertionError("the row must not be read again")

    for name in ("get_driver_merged_frame", "get_telemetry_frame_rows"):
        monkeypatch.setattr(models.get_cache(), name, forbidden)
    third = session.laps.pick_drivers(driver).telemetry
    part = session.laps.pick_drivers(driver).iloc[1:].telemetry  # any selection of its laps
    assert set(part["LapNumber"]) == {2, 3}
    assert len(first) == 3 * ROWS - 2
    for tel in (second, third):
        assert tel is not first
        assert tel.session is session
        _same(tel, first)
    others = set(DRIVERS) - {driver}
    assert not any(session._memo.driver_source(d).decodable for d in others)


def test_car_data_counts_as_a_request(warm):
    session = warm.session
    car = session.car_data["VER"]
    tel = session.laps.pick_drivers("VER").telemetry
    assert warm.reads == [("VER", [1, 2, 3])]
    assert session._memo.driver_source("VER").decodable
    assert (car["Time"] == car["SessionTime"]).all()
    _same(tel, _fresh(warm))


def test_the_same_slice_still_returns_the_same_object(warm):
    for _ in range(3):
        rows = warm.session.laps.pick_drivers("VER")
        assert rows.telemetry is rows.telemetry


def test_a_row_that_cannot_be_read_again_falls_back(warm, monkeypatch):
    session = warm.session
    first = session.laps.pick_drivers("VER").telemetry
    source = session._memo.driver_source("VER")
    monkeypatch.setattr(source, "_failed", True)
    assert_frame_equal(session.laps.pick_drivers("VER").telemetry, first, check_exact=True)


def test_a_mock_attribute_is_not_taken_for_the_record(warm):
    session = warm.session
    session._merged_rows_held = object()
    _ = session.laps.pick_drivers("VER").telemetry
    assert session._merged_rows_held == {"VER": False}


def test_a_session_holds_the_rows_of_the_first_drivers_only(warm, monkeypatch):
    """A row is 11-17 MB in a race: 20 of them doubled the memory of a script."""
    monkeypatch.setattr(models, "_MERGED_ROWS_HELD", 2)
    session = warm.session
    for _ in range(3):
        for driver in DRIVERS:
            _same(session.laps.pick_drivers(driver).telemetry, _fresh(warm, driver))
    held = [d for d in DRIVERS if session._memo.driver_source(d).decodable]
    assert held == list(DRIVERS[:2])


def _set_column(tel):
    tel["Speed"] = 0.0


def _set_loc(tel):
    tel.loc[2, "Speed"] = -1.0


def _set_iloc_masked(tel):
    tel.iloc[3, tel.columns.get_loc("nGear")] = 1


def _set_text(tel):
    tel.loc[0, "Driver"] = "XXX"


def _set_row_mask(tel):
    tel.loc[tel["LapNumber"] == 2, ["Speed", "RPM", "X"]] = 0.0


def _multiply(tel):
    tel["Throttle"] *= 2


def _columns(tel):
    tel["Added"] = 1
    del tel["RPM"]
    tel.insert(0, "First", 0)


def _inplace(tel):
    tel.rename(columns={"Speed": "v"}, inplace=True)  # noqa: PD002
    tel.sort_values("v", ascending=False, inplace=True)  # noqa: PD002


def _labels(tel):
    tel.index.name = "row"
    tel.columns.name = "channel"
    tel.index = range(100, 100 + len(tel))
    tel.columns = [f"c{i}" for i in range(tel.shape[1])]


def _metadata(tel):
    tel.attrs["note"] = "mine"
    tel.driver = "XXX"
    tel.session = None


EDITS = [
    _set_column,
    _set_loc,
    _set_iloc_masked,
    _set_text,
    _set_row_mask,
    _multiply,
    _columns,
    _inplace,
    _labels,
    _metadata,
]


@pytest.mark.parametrize("edit", EDITS, ids=lambda f: f.__name__.strip("_"))
@pytest.mark.parametrize("driver", ["VER", "LEC"])
def test_an_edited_frame_changes_no_other(warm, edit, driver):
    expected = _fresh(warm, driver)
    laps = warm.session.laps
    held = []
    for _ in range(3):
        tel = laps.pick_drivers(driver).telemetry
        _same(tel, expected)
        held.append(laps.pick_drivers(driver).telemetry)
        edit(tel)
    for other in held:
        _same(other, expected)


@pytest.mark.parametrize("turn", [0, 1, 2])
def test_arrays_of_a_frame_do_not_write_through(warm, turn):
    """``to_numpy``/``values``/``array`` are read-only, or their write stays in the frame."""
    expected = _fresh(warm)
    laps = warm.session.laps
    for _ in range(turn):
        _ = laps.pick_drivers("VER").telemetry
    tel = laps.pick_drivers("VER").telemetry
    for name in tel.columns:
        for take in (lambda c: c.to_numpy(), lambda c: c.values, lambda c: c.array):
            array = take(tel[name])
            try:
                array[0] = array[1]
                array[-1] = array[0]
                if name in ("nGear", "LapNumber", "DRS"):
                    array[2] = 5
            except (ValueError, TypeError):
                continue
    _same(laps.pick_drivers("VER").telemetry, expected)


def test_an_edited_lap_start_moves_the_time(warm):
    whole = _fresh(warm)
    for _ in range(3):
        moved = warm.session.laps.pick_drivers("VER").copy()
        moved["LapStartTime"] = moved["LapStartTime"] - pd.Timedelta(seconds=7)
        shifted = moved.telemetry
        assert (shifted["Time"] - whole["Time"] == pd.Timedelta(seconds=7)).all()
        back = warm.session.laps.pick_drivers("VER").iloc[::-1].telemetry
        _same(back, whole)  # put in clock order
