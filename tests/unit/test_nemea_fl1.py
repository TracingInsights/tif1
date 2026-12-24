"""Nemea FL1: one driver's merged telemetry is built once, over the samples it keeps."""

from __future__ import annotations

import os
import signal
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import numpy as np
import pandas as pd
import pytest
from pandas.testing import assert_frame_equal

import tif1.cache as cache_mod
from tif1.cache import _PANDAS_DRIVER_TABLE, Cache
from tif1.core_utils import frame_codec
from tif1.core_utils.helpers import _create_telemetry_df
from tif1.models import Laps, Telemetry

GP = "Monaco%20Grand%20Prix"
KEY = (2026, GP, "Race")
ROWS = 6
START_NS = 395 * 10**9
DATE_NS = pd.Timestamp("2026-06-07 15:01:35").value


def _lap(lap: int, ahead: Any = "16", speed: float = 200.0) -> pd.DataFrame:
    """A lap whose first sample repeats the last one of the lap before."""
    aheads = list(ahead) if isinstance(ahead, list) else [ahead] * ROWS
    payload = {
        "time": [0.5 * i for i in range(ROWS)],
        "rpm": [10000.0 + lap * 100 + i for i in range(ROWS)],
        "speed": [speed + lap * 10 + i for i in range(ROWS)],
        "gear": [7, 7, 8, 8, 7, 6],
        "throttle": [99.5] * ROWS,
        "brake": [False, True] * 3,
        "drs": [0] * ROWS,
        "distance": [14.0 * i for i in range(ROWS)],
        "rel_distance": [i / (ROWS - 1) for i in range(ROWS)],
        "DriverAhead": aheads,
        "DistanceToDriverAhead": [12.5] * ROWS,
        "x": [float(i) for i in range(ROWS)],
        "y": [1.0] * ROWS,
        "z": [2.0] * ROWS,
    }
    offset = int((lap - 1) * (ROWS - 1) * 0.5 * 1e9)
    frame = _create_telemetry_df(
        payload, "VER", lap, "pandas", clock=(START_NS + offset, DATE_NS + offset)
    )
    assert frame is not None
    return frame


MIXED = [None, "16", "44", "44", None, "1"]
#: One layout, one with missing strings, two and three stretches of two layouts, a later layout.
LAPS = {
    "one": {lap: _lap(lap, "16") for lap in (1, 2, 3, 4)},
    "holes": {1: _lap(1, MIXED), 2: _lap(2, "16"), 3: _lap(3, MIXED), 4: _lap(4, "81")},
    "two": {1: _lap(1), 2: _lap(2, None), 3: _lap(3, MIXED), 4: _lap(4, "44")},
    "first": {1: _lap(1, None), 2: _lap(2), 3: _lap(3, MIXED), 4: _lap(4)},
}
SELECTIONS = [[1, 2, 3, 4], [1, 2], [3], [2, 4], [4, 1, 3], [3, 2, 1], [2, 2, 3], [1, 3, 2, 4]]


def _same(left: Any, right: Any) -> None:
    assert type(left) is type(right)
    assert_frame_equal(left, right, check_exact=True, check_column_type=True)
    assert type(left.index) is type(right.index)
    layout = [
        [(type(b), b.dtype, b.mgr_locs.as_array.tolist()) for b in f._mgr.blocks]
        for f in (left, right)
    ]
    assert layout[0] == layout[1]
    for name in left.columns:  # assert_frame_equal takes None and nan as the same
        if left[name].dtype == object:
            kinds = [[type(v) for v in f[name].to_numpy()] for f in (left, right)]
            assert kinds[0] == kinds[1]


def _blob(laps: dict[int, pd.DataFrame]) -> bytearray:
    blob, leftovers = frame_codec.encode_driver_frames(list(laps.items()))
    assert blob is not None
    assert not leftovers
    return bytearray(blob)


# -- the decode --------------------------------------------------------------------


@pytest.mark.parametrize("drop_repeats", [True, False])
@pytest.mark.parametrize("wanted", SELECTIONS, ids=str)
@pytest.mark.parametrize("rows", LAPS)
def test_the_frame_equals_the_one_of_a_full_decode(rows, wanted, drop_repeats):
    blob = _blob(LAPS[rows])
    full = frame_codec.DriverFrameSource(bytearray(blob), Telemetry)
    expected = full.merged(wanted, drop_repeats=drop_repeats)
    got = frame_codec.decode_driver_merged(blob, wanted, Telemetry, drop_repeats=drop_repeats)
    _same(got, expected)
    assert (got.session, got.driver) == (None, None)


def test_layouts_that_do_not_join_by_column_take_the_concat(monkeypatch):
    monkeypatch.setattr(frame_codec.DriverFrameSource, "_joined_pieces", lambda *_a: None)
    blob = _blob(LAPS["two"])
    expected = frame_codec.DriverFrameSource(bytearray(blob), Telemetry).merged([1, 2, 3, 4])
    _same(frame_codec.decode_driver_merged(blob, [1, 2, 3, 4], Telemetry), expected)


def test_text_of_several_rows_joins_as_one_array():
    first = (["16", "é"], np.array([0, -1, 1], dtype="int32"))
    second = (["1", "16"], np.array([1, -1, 0], dtype="int32"))
    joined = frame_codec._joined_str_codes([first, second])
    assert joined.dtype == pd.array(["a"], dtype="str").dtype
    missing = float("nan")
    expected = pd.Series(["16", missing, "é", "16", missing, "1"], dtype="str")
    pd.testing.assert_series_equal(pd.Series(joined), expected)


def test_a_lap_that_is_not_stored_gives_no_frame():
    assert frame_codec.decode_driver_merged(_blob(LAPS["one"]), [1, 9], Telemetry) is None


@pytest.mark.parametrize("rows", LAPS)
def test_a_code_outside_the_dictionary_is_a_damaged_row(rows, monkeypatch):
    blob = _blob(LAPS[rows])
    source = frame_codec.DriverFrameSource

    class Damaged(source):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            for _columns, _laps, _offsets, parts in self._groups:
                for part in parts:
                    if part[0] == "strcodes":
                        part[4][:] = 99
                    elif part[0] == "objcodes":
                        for _cats, codes in part[2]:
                            if codes is not None:
                                codes[:] = 99

    monkeypatch.setattr(frame_codec, "DriverFrameSource", Damaged)
    with pytest.raises(ValueError, match="corrupt driver blob body"):
        frame_codec.decode_driver_merged(blob, [1, 2, 3, 4], Telemetry)


# -- the read ----------------------------------------------------------------------


@pytest.fixture
def cache(tmp_path, monkeypatch):
    monkeypatch.setattr(cache_mod, "_COMMIT_DELAY_S", 60.0)  # writes stay pending
    store = Cache(cache_dir=tmp_path)
    yield store
    store.close()


def _store(cache: Cache, driver: str, laps: dict[int, pd.DataFrame]) -> None:
    batch = [(driver, lap, frame) for lap, frame in laps.items()]
    assert cache.set_telemetry_frames_batch(*KEY, batch) == len(batch)


def _read(cache: Cache, driver: str = "VER", laps: tuple[int, ...] = (1, 2, 3, 4)) -> Any:
    return cache.get_driver_merged_frame(*KEY, driver, list(laps), Telemetry, drop_repeats=True)


def _expected(laps: dict[int, pd.DataFrame]) -> Any:
    source = frame_codec.DriverFrameSource(_blob(laps), Telemetry)
    return source.merged([1, 2, 3, 4], drop_repeats=True)


def test_a_missing_row_gives_no_frame(cache):
    _store(cache, "VER", LAPS["two"])
    cache.conn.commit()
    _same(_read(cache), _expected(LAPS["two"]))
    assert _read(cache, "HAM") is None


def test_a_pending_write_is_seen_and_not_committed(cache):
    _store(cache, "VER", LAPS["one"])
    assert cache.conn.in_transaction
    _same(_read(cache), _expected(LAPS["one"]))
    assert cache.conn.in_transaction
    other = sqlite3.connect(cache.db_path)
    assert other.execute(f"SELECT count(*) FROM {_PANDAS_DRIVER_TABLE}").fetchone() == (0,)
    other.close()


@pytest.mark.parametrize("damage", ["cut", "empty", "text", "null"])
def test_a_damaged_row_is_a_miss(cache, damage):
    _store(cache, "VER", LAPS["one"])
    frame = cache.conn.execute(f"SELECT frame FROM {_PANDAS_DRIVER_TABLE}").fetchone()[0]
    value: Any = {"cut": frame[: len(frame) // 2], "empty": b"", "text": "x", "null": None}[damage]
    cache.conn.execute(f"UPDATE {_PANDAS_DRIVER_TABLE} SET frame = ?", (value,))
    cache.conn.commit()
    assert _read(cache) is None


def test_a_closed_cache_gives_no_frame(tmp_path):
    store = Cache(cache_dir=tmp_path)
    _store(store, "VER", LAPS["one"])
    conn = store.conn
    store.close()
    assert _read(store) is None
    store.conn = conn  # a connection closed under the reader
    assert _read(store) is None
    store.conn = None


def test_threads_read_whole_frames_of_their_own(cache):
    for driver, rows in zip(("VER", "HAM", "LEC", "NOR"), LAPS, strict=True):
        _store(cache, driver, LAPS[rows])
    cache.conn.commit()
    wanted = [(driver, rows) for driver, rows in zip(("VER", "HAM", "LEC", "NOR"), LAPS)] * 6
    with ThreadPoolExecutor(4) as pool:
        frames = list(pool.map(lambda item: _read(cache, item[0]), wanted))
    for (_driver, rows), frame in zip(wanted, frames, strict=True):
        _same(frame, _expected(LAPS[rows]))


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork")
@pytest.mark.filterwarnings("ignore::DeprecationWarning")
def test_a_forked_child_reads_the_same_frame(cache):
    _store(cache, "VER", LAPS["two"])
    cache.conn.commit()
    expected = _read(cache)
    pid = os.fork()
    if pid == 0:  # pragma: no cover - the child reports by its exit code
        code = 1
        try:
            _same(_read(cache), expected)
            code = 0
        finally:
            os._exit(code)
    deadline = time.monotonic() + 60
    while not (ended := os.waitpid(pid, os.WNOHANG))[0]:
        if time.monotonic() > deadline:
            os.kill(pid, signal.SIGKILL)
            os.waitpid(pid, 0)
            pytest.fail("the forked child hangs")
        time.sleep(0.01)
    assert os.waitstatus_to_exitcode(ended[1]) == 0
    _same(_read(cache), expected)


# -- edits -------------------------------------------------------------------------


@pytest.mark.parametrize("rows", LAPS)
def test_an_edit_of_any_array_reaches_no_later_frame(cache, rows):
    _store(cache, "VER", LAPS[rows])
    cache.conn.commit()
    expected = _expected(LAPS[rows])
    tel = _read(cache)
    held = _read(cache)
    for name in tel.columns:
        column = tel[name]
        for source in (column.to_numpy(), column.values, getattr(column.array, "_data", None)):
            if isinstance(source, np.ndarray):
                values = source.view()
                try:
                    values.flags.writeable = True
                except ValueError:
                    continue
                values[:] = values[::-1].copy()
        try:
            column.array[0] = column.array[-1]
        except (TypeError, ValueError):
            pass
    _same(held, expected)
    _same(_read(cache), expected)


# -- the lap list -------------------------------------------------------------------


def _laps_table(**columns: Any) -> Any:
    table: dict[str, Any] = {
        "Driver": pd.Categorical(["VER", "VER", "HAM", "VER", None]),
        "LapNumber": pd.array([1, None, 2, 4, 5], dtype="Int64"),
    }
    return Laps(pd.DataFrame({**table, **columns}))


REFS = {
    "session table": {},
    "whole laps": {"LapNumber": pd.array([1, 2, 3, 4, 5], dtype="Int64")},
    "float laps": {"LapNumber": [1.0, np.nan, 2.0, 4.0, 5.0]},
    "plain laps": {"LapNumber": np.arange(5)},
    "object laps": {"LapNumber": np.array([1, None, 2, 4, 5], dtype=object)},
    "text drivers": {"Driver": ["VER", "VER", "HAM", "VER", None]},
    "number drivers": {"Driver": pd.Categorical([1, 1, 44, 1, None])},
}


@pytest.mark.parametrize("name", REFS)
def test_the_lap_list_is_the_one_pandas_gives(name):
    laps = _laps_table(**REFS[name])
    for part in (laps, laps.iloc[::-1], laps.iloc[:0], laps.iloc[4:]):
        frame = part[["Driver", "LapNumber"]].dropna()
        expected = [(str(d), int(n)) for d, n in zip(frame["Driver"], frame["LapNumber"])]
        refs = part._telemetry_refs()
        assert refs == expected
        assert all(type(d) is str and type(n) is int for d, n in refs)


def test_an_infinite_lap_number_still_raises():
    with pytest.raises(OverflowError):
        _laps_table(LapNumber=[1.0, 2.0, np.inf, 4.0, 5.0])._telemetry_refs()


def test_several_drivers_still_raise():
    laps = _laps_table()
    assert laps["Driver"].dtype == "category"
    for part in (laps, laps.iloc[[1, 4]], laps.astype({"Driver": object})):
        with pytest.raises(ValueError, match="multiple drivers"):
            _ = part.telemetry
