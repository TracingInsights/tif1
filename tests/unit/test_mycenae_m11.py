"""Mycenae M11: the pooled polars tier read without polars' async engine.

With four or more drivers and pyarrow not imported, each worker reads its own
IPC row on a reader connection and decodes it with polars' eager stream reader
(``pl.read_ipc`` is a query plan per row and starts the engine's threads). A
row the reader's snapshot does not hold as the index query described it is read
on the main connection; a row the stream reader rejects goes to ``pl.read_ipc``.
"""

from __future__ import annotations

import datetime as dt
import io
import json
import sqlite3
import subprocess
import sys

import pytest

import tif1.cache as cache_mod
from tif1.cache import _POLARS_IPC_TABLE, Cache

pl = pytest.importorskip("polars")
from polars.testing import assert_frame_equal  # noqa: E402

KEY = (2026, "Bahrain%20Grand%20Prix", "Race")
DRIVERS = ("VER", "LEC", "HAM", "SAI", "NOR")
LAPS = (1, 2, 5)
_T0 = dt.datetime(2026, 4, 12, 15)  # noqa: DTZ001 - the tier stores naive UTC


def _frame(driver: str, lap: int) -> pl.DataFrame:
    n = lap + 2
    clock = pl.Series([i * 250_000_000 for i in range(n)])
    return pl.DataFrame(
        {
            "Date": pl.Series([_T0 + dt.timedelta(seconds=i) for i in range(n)]),
            "SessionTime": clock.cast(pl.Duration("ns")),
            "DriverAhead": ["81", None, "4", *[None] * (n - 3)],
            "Speed": [200.0 + lap, None, *[201.5] * (n - 2)],
            "nGear": [7] * n,
            "Brake": [False, True, None, *[False] * (n - 3)],
            "Source": pl.Series(["car", *["pos"] * (n - 1)], dtype=pl.Categorical),
            "Driver": [driver] * n,
            "LapNumber": [lap] * n,
        }
    )


@pytest.fixture
def cache(tmp_path, monkeypatch):
    """A cache holding every driver's committed row, read as if pyarrow were not imported."""
    monkeypatch.setattr(cache_mod, "_ipc_reader_prefers_arrow", lambda: False)
    monkeypatch.setattr(cache_mod.os, "cpu_count", lambda: 4)
    monkeypatch.setattr(cache_mod, "_COMMIT_DELAY_S", 60.0)  # an uncommitted row stays so
    cache = Cache(cache_dir=tmp_path)
    batch = [(d, lap, _frame(d, lap)) for d in DRIVERS for lap in LAPS]
    assert cache.set_telemetry_frames_batch(*KEY, batch, lib="polars") == len(batch)
    cache.conn.commit()
    yield cache
    cache.close()


@pytest.fixture
def main_reads(cache, monkeypatch):
    """The drivers whose row was read on the main connection."""
    drivers: list[str] = []
    original = cache._read_polars_row_locked

    def counting(session_key, driver):
        drivers.append(driver)
        return original(session_key, driver)

    monkeypatch.setattr(cache, "_read_polars_row_locked", counting)
    return drivers


def _read(cache, refs=None):
    refs = refs or [(d, lap) for d in DRIVERS for lap in LAPS]
    return cache.get_telemetry_frames_batch(*KEY, refs, lib="polars")


def _refuse(monkeypatch):
    def refuse(*_args, **_kwargs):
        raise AssertionError("pl.read_ipc was called")

    monkeypatch.setattr(pl, "read_ipc", refuse)


def test_workers_read_every_row_without_a_query_plan(cache, main_reads, monkeypatch):
    _refuse(monkeypatch)
    hits = _read(cache)
    assert set(hits) == {(d, lap) for d in DRIVERS for lap in LAPS}
    for (driver, lap), frame in hits.items():
        assert_frame_equal(frame, _frame(driver, lap), check_exact=True)
        assert frame.schema == _frame(driver, lap).schema
        assert frame.n_chunks("all") == [1] * frame.width
    assert main_reads == []
    assert 1 <= len(cache._idle_readers) <= cache._reader_cap
    assert not any(reader.in_transaction for reader in cache._idle_readers)


def test_same_frames_in_the_same_order_as_read_ipc(cache, monkeypatch):
    fast = _read(cache)
    monkeypatch.setattr(cache_mod, "_IPC_STREAM_READER", False)
    slow = _read(cache)
    assert list(fast) == list(slow)
    for ref, frame in slow.items():
        assert_frame_equal(fast[ref], frame, check_exact=True)
        assert fast[ref].schema == frame.schema


def test_wanted_laps_and_missing_drivers(cache):
    refs = [("VER", 2), ("LEC", 9), ("HAM", 5), ("SAI", 1), ("GAS", 1)]
    assert set(_read(cache, refs)) == {("VER", 2), ("HAM", 5), ("SAI", 1)}


def test_a_session_without_rows_is_a_miss(cache):
    refs = [(d, 1) for d in DRIVERS]
    assert cache.get_telemetry_frames_batch(2026, "Nowhere", "Race", refs, lib="polars") == {}


def test_an_uncommitted_row_is_read_on_the_main_connection(cache, main_reads):
    newer = _frame("LEC", 9)
    assert cache.set_telemetry_frames_batch(*KEY, [("LEC", 9, newer)], lib="polars") == 1
    assert cache.conn.in_transaction
    hits = _read(cache, [(d, lap) for d in DRIVERS for lap in (1, 9)])
    assert main_reads == ["LEC"]
    assert_frame_equal(hits[("LEC", 9)], newer, check_exact=True)
    assert_frame_equal(hits[("LEC", 1)], _frame("LEC", 1), check_exact=True)
    assert ("VER", 1) in hits


def test_a_row_replaced_after_the_index_query_is_read_whole(cache, main_reads, monkeypatch):
    original = cache_mod._reader_polars_row
    newer = _frame("LEC", 9)

    def replacing(conn, session_key, driver, rowid, nbytes):
        if driver == "LEC":
            cache.set_telemetry_frames_batch(*KEY, [("LEC", 9, newer)], lib="polars")
            with cache._sqlite_lock:
                cache.conn.commit()
        return original(conn, session_key, driver, rowid, nbytes)

    monkeypatch.setattr(cache_mod, "_reader_polars_row", replacing)
    hits = _read(cache, [(d, lap) for d in DRIVERS for lap in (5, 9)])
    assert main_reads == ["LEC"]
    # The spans come with the new blob, so its laps are cut where they are.
    assert_frame_equal(hits[("LEC", 5)], _frame("LEC", 5), check_exact=True)
    assert_frame_equal(hits[("LEC", 9)], newer, check_exact=True)


def test_a_row_deleted_after_the_index_query_is_a_miss(cache, monkeypatch):
    original = cache_mod._reader_polars_row

    def deleting(conn, session_key, driver, rowid, nbytes):
        if driver == "LEC":
            with cache._sqlite_lock:
                cache.conn.execute(f"DELETE FROM {_POLARS_IPC_TABLE} WHERE driver = 'LEC'")
                cache.conn.commit()
        return original(conn, session_key, driver, rowid, nbytes)

    monkeypatch.setattr(cache_mod, "_reader_polars_row", deleting)
    assert {driver for driver, _ in _read(cache)} == set(DRIVERS) - {"LEC"}


@pytest.mark.parametrize("failure", ["open", "read"])
def test_a_reader_that_fails_falls_back_to_the_main_connection(
    cache, main_reads, monkeypatch, failure
):
    def failing(*_args):
        raise sqlite3.OperationalError("cannot open blob")

    if failure == "open":
        monkeypatch.setattr(cache, "_open_reader", lambda: None)
    else:
        monkeypatch.setattr(cache_mod, "_reader_polars_row", failing)
    hits = _read(cache)
    assert sorted(main_reads) == sorted(DRIVERS)
    for (driver, lap), frame in hits.items():
        assert_frame_equal(frame, _frame(driver, lap), check_exact=True)
    assert len(hits) == len(DRIVERS) * len(LAPS)


def _store(cache, driver, blob):
    cache.conn.execute(f"UPDATE {_POLARS_IPC_TABLE} SET frame = ? WHERE driver = ?", (blob, driver))
    cache.conn.commit()


@pytest.mark.parametrize("cut", [0, 5, 8, 300], ids=["empty", "magic", "header", "truncated"])
def test_corrupt_rows_are_misses(cache, cut):
    blob = cache.conn.execute(
        f"SELECT frame FROM {_POLARS_IPC_TABLE} WHERE driver = 'LEC'"
    ).fetchone()[0]
    _store(cache, "LEC", blob[:cut])
    _store(cache, "HAM", None)
    _store(cache, "SAI", b"garbage")
    assert {driver for driver, _ in _read(cache)} == {"VER", "NOR"}


def test_a_row_cut_anywhere_costs_only_its_driver(cache):
    blob = cache.conn.execute(
        f"SELECT frame FROM {_POLARS_IPC_TABLE} WHERE driver = 'LEC'"
    ).fetchone()[0]
    refs = [(d, 1) for d in ("VER", "LEC", "HAM", "NOR")]
    others = {ref for ref in refs if ref[0] != "LEC"}
    for cut in range(8, len(blob) - 8, 8):
        _store(cache, "LEC", blob[:cut])
        assert set(_read(cache, refs)) - {("LEC", 1)} == others, cut


def test_a_row_of_another_writer_goes_through_read_ipc(cache, main_reads, monkeypatch):
    buffer = io.BytesIO()
    pl.concat([_frame("LEC", lap) for lap in LAPS]).write_ipc(buffer, compression="lz4")
    _store(cache, "LEC", buffer.getvalue())
    monkeypatch.setattr(cache_mod, "_polars_ipc_stream_frame", lambda _body: None)
    hits = _read(cache)
    for lap in LAPS:
        assert_frame_equal(hits[("LEC", lap)], _frame("LEC", lap), check_exact=True)
    assert len(hits) == len(DRIVERS) * len(LAPS)
    assert main_reads == []


_CHILD = """
import json, os, sys
from pathlib import Path
import tif1.cache as c
drivers = sys.argv[2].split(",")
cache = c.Cache(cache_dir=Path(sys.argv[1]))
refs = [(d, 1) for d in drivers]
hits = cache.get_telemetry_frames_batch(2026, "Bahrain%20Grand%20Prix", "Race", refs, lib="polars")
tasks = "/proc/self/task"
names = []
for task in os.listdir(tasks) if os.path.isdir(tasks) else []:
    try:
        names.append(Path(tasks, task, "comm").read_text(encoding="utf-8"))
    except OSError:  # a joined worker that is still listed
        pass
print(json.dumps({
    "hits": len(hits),
    "modules": [m for m in ("pandas", "numpy", "pyarrow") if m in sys.modules],
    "engine": [n for n in names if "tokio" in n or "async" in n],
}))
"""


def test_a_fresh_process_starts_no_engine_threads_and_imports_nothing(cache, tmp_path):
    cache.close()
    proc = subprocess.run(
        [sys.executable, "-c", _CHILD, str(tmp_path), ",".join(DRIVERS)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    got = json.loads(proc.stdout.splitlines()[-1])
    assert got == {"hits": len(DRIVERS), "modules": [], "engine": []}


def test_sqlite_errors_on_rows_are_one_warning(cache, monkeypatch, caplog):
    def broken_reader(*_args):
        raise sqlite3.OperationalError("disk I/O error")

    original = cache._read_polars_row_locked

    def broken_main(session_key, driver):
        if driver in ("LEC", "HAM"):
            raise sqlite3.OperationalError("disk I/O error")
        return original(session_key, driver)

    monkeypatch.setattr(cache_mod, "_reader_polars_row", broken_reader)
    monkeypatch.setattr(cache, "_read_polars_row_locked", broken_main)
    with caplog.at_level("DEBUG", logger=cache_mod.logger.name):
        hits = _read(cache)
    assert {driver for driver, _lap in hits} == set(DRIVERS) - {"LEC", "HAM"}
    records = [r for r in caplog.records if "disk I/O error" in r.getMessage()]
    assert [r.levelname for r in records] == ["WARNING"]
    assert "LEC" in records[0].getMessage()
    assert "HAM" in records[0].getMessage()
