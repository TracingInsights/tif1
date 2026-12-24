"""Nemea NF4: a polars driver's laps are cut from its own tier frame.

The batch read used to concatenate the driver frames and slice the whole. The
keys, their order and the frames must be those of that read, and a driver row
whose lap spans are wrong must not cost the other drivers their laps.
"""

from __future__ import annotations

import datetime as dt
import json

import pytest

import tif1.cache as cache_mod
from tif1.cache import _POLARS_IPC_TABLE, Cache, _cut_polars_laps

pl = pytest.importorskip("polars")
from polars.testing import assert_frame_equal  # noqa: E402

KEY = (2026, "Bahrain%20Grand%20Prix", "Race")
DRIVERS = ("ALO", "GAS", "HAM", "LEC", "VER")
LAPS = (1, 2, 5)
_T0 = dt.datetime(2026, 4, 12, 15)  # noqa: DTZ001 - the tier stores naive UTC


def _frame(driver: str, lap: int, **extra) -> pl.DataFrame:
    n = lap + 2
    clock = pl.Series([i * 250_000_000 for i in range(n)])
    return pl.DataFrame(
        {
            "Date": pl.Series([_T0 + dt.timedelta(seconds=i) for i in range(n)]),
            "SessionTime": clock.cast(pl.Duration("ns")),
            "DriverAhead": ["81", None, *["4"] * (n - 2)],
            "Speed": [200.0 + lap, None, *[201.5] * (n - 2)],
            "Source": pl.Series(["car", *["pos"] * (n - 1)], dtype=pl.Categorical),
            "Driver": [driver] * n,
            "LapNumber": [lap] * n,
            **{name: [value] * n for name, value in extra.items()},
        }
    )


@pytest.fixture
def cache(tmp_path, monkeypatch):
    """An empty cache that reads its rows as if pyarrow were not imported."""
    monkeypatch.setattr(cache_mod, "_ipc_reader_prefers_arrow", lambda: False)
    monkeypatch.setattr(cache_mod.os, "cpu_count", lambda: 4)
    cache = Cache(cache_dir=tmp_path)
    yield cache
    cache.close()


def _store(cache, frames):
    batch = [(driver, lap, frame) for (driver, lap), frame in frames.items()]
    assert cache.set_telemetry_frames_batch(*KEY, batch, lib="polars") == len(batch)
    cache.conn.commit()


def _read(cache, refs):
    return cache.get_telemetry_frames_batch(*KEY, list(refs), lib="polars")


def test_laps_come_back_in_stored_order_with_one_chunk(cache):
    frames = {(d, lap): _frame(d, lap) for d in DRIVERS for lap in LAPS}
    _store(cache, frames)
    hits = _read(cache, frames)
    assert list(hits) == list(frames)
    for ref, frame in hits.items():
        assert type(frame) is pl.DataFrame
        assert frame.schema == frames[ref].schema
        assert frame.n_chunks("all") == [1] * frame.width
        assert_frame_equal(frame, frames[ref], check_exact=True)


def test_drivers_of_another_schema_follow_the_first_schema(cache):
    """The key order of the concatenated read: schema by schema, as first met."""
    frames = {
        (d, lap): _frame(d, lap, **({"Extra": 1.5} if d in ("GAS", "LEC") else {}))
        for d in DRIVERS
        for lap in LAPS
    }
    _store(cache, frames)
    hits = _read(cache, frames)
    order = ("ALO", "HAM", "VER", "GAS", "LEC")
    assert list(hits) == [(d, lap) for d in order for lap in LAPS]
    for ref, frame in hits.items():
        assert_frame_equal(frame, frames[ref], check_exact=True)


@pytest.mark.parametrize("drivers", [DRIVERS, DRIVERS[:2]])
def test_wrong_lap_spans_only_cost_their_driver(cache, drivers):
    frames = {(d, lap): _frame(d, lap) for d in drivers for lap in LAPS}
    _store(cache, frames)
    cache.conn.execute(
        f"UPDATE {_POLARS_IPC_TABLE} SET laps = ? WHERE driver = 'ALO'",
        (json.dumps([[1, 3], [2, 4]]),),
    )
    cache.conn.commit()
    assert list(_read(cache, frames)) == [ref for ref in frames if ref[0] != "ALO"]


def test_cut_keeps_wanted_laps_and_empty_laps():
    frame = pl.concat([_frame("VER", 1), _frame("VER", 2)], rechunk=True)
    row = ("VER", [[1, 3], [3, 0], [2, 4]], frame, 7, None)
    driver, laps, _, height, error = _cut_polars_laps(row, {"VER": {2, 3, 9}})
    assert (driver, height, error) == ("VER", 7, None)
    assert list(laps) == [("VER", 3), ("VER", 2)]
    assert laps["VER", 3].height == 0
    assert laps["VER", 3].schema == frame.schema
    assert_frame_equal(laps["VER", 2], _frame("VER", 2), check_exact=True)


@pytest.mark.parametrize("spans", [[[1, 3]], [[1, 3], [2, 5]], [[1, None]], 7])
def test_cut_turns_wrong_spans_into_the_error_of_the_row(spans):
    frame = pl.concat([_frame("VER", 1), _frame("VER", 2)], rechunk=True)
    driver, laps, cut, height, error = _cut_polars_laps(
        ("VER", spans, frame, 7, None), {"VER": {1, 2}}
    )
    assert (driver, laps, cut, height) == ("VER", None, None, 0)
    assert isinstance(error, (TypeError, ValueError))
    failed = ("VER", None, None, 0, OSError("gone"))
    assert _cut_polars_laps(failed, {"VER": {1}}) is failed


def test_the_pooled_read_does_not_concatenate(cache, monkeypatch):
    """``pl.concat`` starts polars' thread pool, one thread per CPU."""
    frames = {(d, lap): _frame(d, lap) for d in DRIVERS for lap in LAPS}
    _store(cache, frames)

    def refuse(*_args, **_kwargs):
        raise AssertionError("pl.concat was called")

    monkeypatch.setattr(pl, "concat", refuse)
    assert list(_read(cache, frames)) == list(frames)


@pytest.mark.parametrize(("cpus", "workers"), [(2, 2), (4, 4), (32, 5)])
def test_no_more_workers_than_cpus_or_drivers(cache, monkeypatch, cpus, workers):
    from concurrent import futures

    frames = {(d, 1): _frame(d, 1) for d in DRIVERS}
    _store(cache, frames)
    sizes = []

    class Pool(futures.ThreadPoolExecutor):
        def __init__(self, max_workers=None):
            sizes.append(max_workers)
            super().__init__(max_workers=max_workers)

    monkeypatch.setattr(futures, "ThreadPoolExecutor", Pool)
    monkeypatch.setattr(cache_mod.os, "cpu_count", lambda: cpus)
    assert list(_read(cache, frames)) == list(frames)
    assert sizes == [workers]
