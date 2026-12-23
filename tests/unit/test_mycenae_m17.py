"""Mycenae M17: several processes on one cache.

A batched write used to keep SQLite's write lock until 100 writes or
``close()``, so an idle process blocked the writes of every other one, and a
write refused with "database is locked" left its connection on one snapshot.
Every test uses two connections to one file, as two processes have.
"""

from __future__ import annotations

import gc
import sqlite3
import threading
import time
import weakref

import pytest

import tif1.cache as cache_mod
from tif1.cache import Cache

TEL = (2025, "Bahrain%20Grand%20Prix", "Race", "VER", 1)


def _wait_until(condition, timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.005)
    return bool(condition())


@pytest.fixture
def other(tmp_path):
    """A second connection to the cache file, with a short lock wait."""
    Cache(tmp_path).close()
    conn = sqlite3.connect(tmp_path / "cache.sqlite", timeout=0.05)
    yield conn
    conn.close()


@pytest.fixture
def short_delay(monkeypatch):
    monkeypatch.setattr(cache_mod, "_COMMIT_DELAY_S", 0.02)


@pytest.fixture
def no_delayed_commit(monkeypatch):
    """The thread never commits during the test."""
    monkeypatch.setattr(cache_mod, "_COMMIT_DELAY_S", 3600.0)


def _locked_cache(tmp_path) -> Cache:
    cache = Cache(tmp_path)
    cache.conn.execute("PRAGMA busy_timeout=20")
    return cache


WRITES = {
    "json": lambda c: c.set("k", {"a": 1}),
    "raw": lambda c: c.set_raw("k", b'{"a":1}'),
    "telemetry": lambda c: c.set_telemetry(*TEL, {"tel": {"time": [0.1]}}),
    "missing": lambda c: c.record_missing("k"),
    "laps": lambda c: c.set_laps_frame(*TEL[:3], {"any": "object"}),
}


@pytest.mark.parametrize("write", WRITES.values(), ids=WRITES.keys())
def test_an_idle_cache_commits_and_releases_the_write_lock(tmp_path, other, short_delay, write):
    cache = Cache(tmp_path)
    try:
        write(cache)
        assert _wait_until(lambda: cache._pending_writes == 0)
        assert not cache.conn.in_transaction
        other.execute("INSERT INTO cache VALUES ('other', '{}')")  # not locked
        other.commit()
        assert cache.has_json_entry("other")
    finally:
        cache.close()


def test_a_later_burst_is_committed_too(tmp_path, other, short_delay):
    cache = Cache(tmp_path)
    try:
        for key in ("first", "second"):
            cache.set(key, {})
            assert _wait_until(
                lambda key=key: other.execute(
                    "SELECT 1 FROM cache WHERE key = ?", (key,)
                ).fetchone()
            )
    finally:
        cache.close()


def test_one_thread_serves_a_burst(tmp_path, no_delayed_commit, monkeypatch):
    started = []

    class Recorder:
        def __init__(self, **kwargs):
            assert kwargs["daemon"] is True
            started.append(kwargs["name"])

        def start(self):
            pass

    cache = Cache(tmp_path)
    monkeypatch.setattr(cache_mod.threading, "Thread", Recorder)
    try:
        for i in range(10):
            cache.set(f"k{i}", {})
        assert started == ["tif1-cache-commit"]
        assert cache._pending_writes == 10
    finally:
        monkeypatch.undo()
        cache.close()


@pytest.mark.parametrize("scheduled", [True, False])
def test_a_forked_child_starts_no_thread(tmp_path, monkeypatch, scheduled):
    """It would commit on the connection, and in the transaction, of its parent."""
    cache = Cache(tmp_path)
    cache._commit_scheduled = scheduled
    monkeypatch.setattr(cache_mod.os, "getpid", lambda: -1)
    cache._prefetch_pid = -1  # a prefetch in the child rewrites this one
    monkeypatch.setattr(cache_mod.threading, "Thread", None)  # calling it would fail
    try:
        cache.set("child", {})
        assert cache._pending_writes == 1
    finally:
        monkeypatch.undo()
        cache.close()


def test_reads_start_no_thread(tmp_path, monkeypatch):
    cache = Cache(tmp_path)
    monkeypatch.setattr(cache_mod.threading, "Thread", None)  # calling it would fail
    try:
        assert cache.get("absent") is None
        assert not cache.is_known_missing("absent")
        assert not cache.has_session_data(*TEL[:3])
    finally:
        cache.close()


@pytest.mark.parametrize("reason", ["no threads", "shutdown"])
def test_without_a_thread_the_write_waits_for_close(tmp_path, other, monkeypatch, reason):
    class Refuses:
        def __init__(self, **kwargs):
            pass

        def start(self):
            raise RuntimeError("can't create new thread at interpreter shutdown")

    cache = Cache(tmp_path)
    monkeypatch.setattr(cache_mod.threading, "Thread", Refuses)
    if reason == "no threads":
        monkeypatch.setattr(cache_mod, "THREADS_AVAILABLE", False)
    assert cache.set_laps_frame(*TEL[:3], {"any": "object"}) == 1  # still a success
    assert cache._pending_writes == 1
    cache.close()
    assert other.execute("SELECT count(*) FROM laps_frames").fetchone() == (1,)


def test_the_thread_does_not_keep_a_dropped_cache_alive(tmp_path, other, no_delayed_commit):
    cache = Cache(tmp_path)
    cache.set("k", {})
    ref = weakref.ref(cache)
    del cache
    gc.collect()
    assert ref() is None
    assert other.execute("SELECT count(*) FROM cache").fetchone() == (1,)


def test_dropping_a_missing_verdict_is_committed(tmp_path, other, short_delay):
    cache = Cache(tmp_path)
    try:
        cache.record_missing("k")
        cache.flush()
        cache.discard_missing("k")
        assert _wait_until(lambda: not cache.conn.in_transaction)
        assert other.execute("SELECT count(*) FROM missing_payloads").fetchone() == (0,)
    finally:
        cache.close()


@pytest.mark.parametrize("write", WRITES.values(), ids=WRITES.keys())
def test_a_refused_write_does_not_freeze_the_connection(tmp_path, other, short_delay, write):
    cache = _locked_cache(tmp_path)
    try:
        other.execute("INSERT INTO cache VALUES ('theirs', '{}')")  # holds the lock
        write(cache)
        assert cache._pending_writes == 0
        assert not cache.conn.in_transaction
        assert not cache.has_json_entry("theirs")
        other.commit()
        assert cache.has_json_entry("theirs")  # a fresh snapshot
        cache.set("later", {})
        cache.flush()
        assert other.execute("SELECT 1 FROM cache WHERE key = 'later'").fetchone() == (1,)
    finally:
        cache.close()


def test_a_failed_write_keeps_the_pending_ones(tmp_path, other, no_delayed_commit):
    cache = Cache(tmp_path)
    cache.set("kept", {})
    # An unsupported key type fails after the transaction holds another write.
    cache.set_telemetry(2025, "gp", "Race", object(), 1, {"tel": {}})
    assert cache._pending_writes == 1
    cache.close()
    assert other.execute("SELECT key FROM cache").fetchall() == [("kept",)]


@pytest.mark.parametrize("lib", ["pandas", "polars"])
def test_a_refused_frame_write_does_not_freeze_the_connection(tmp_path, other, short_delay, lib):
    if lib == "pandas":
        frame = pytest.importorskip("pandas").DataFrame({"Speed": [1.0, 2.0]})
    else:
        frame = pytest.importorskip("polars").DataFrame({"Speed": [1.0, 2.0]})
    cache = _locked_cache(tmp_path)
    try:
        other.execute("INSERT INTO cache VALUES ('theirs', '{}')")
        assert cache.set_telemetry_frames_batch(*TEL[:3], [("VER", 1, frame)], lib=lib) == 0
        assert not cache.conn.in_transaction
        other.commit()
        assert cache.has_json_entry("theirs")
        assert cache.set_telemetry_frames_batch(*TEL[:3], [("VER", 1, frame)], lib=lib) == 1
    finally:
        cache.close()


@pytest.fixture
def busy_new_file(tmp_path):
    """A cache file not in WAL mode yet, with a write transaction open on it."""
    conn = sqlite3.connect(tmp_path / "cache.sqlite", isolation_level=None, check_same_thread=False)
    conn.execute("CREATE TABLE theirs (k)")
    conn.execute("BEGIN IMMEDIATE")
    yield conn
    conn.close()


def test_the_wal_switch_waits_for_another_process(tmp_path, busy_new_file):
    release = threading.Timer(0.1, busy_new_file.execute, ("COMMIT",))
    release.start()
    cache = Cache(tmp_path)
    release.join()
    try:
        assert cache.conn is not None
        assert cache.conn.execute("PRAGMA journal_mode").fetchone() == ("wal",)
    finally:
        cache.close()


def test_the_wal_switch_gives_up_after_its_timeout(tmp_path, busy_new_file, monkeypatch):
    monkeypatch.setattr(cache_mod, "_WAL_SWITCH_TIMEOUT_S", 0.05)
    cache = Cache(tmp_path)
    assert cache.conn is None  # uncached, as before
    cache.close()


def test_other_errors_of_the_wal_switch_are_not_retried():
    calls = []

    class Broken:
        def execute(self, sql):
            calls.append(sql)
            raise sqlite3.OperationalError("disk I/O error")

    with pytest.raises(sqlite3.OperationalError, match="disk I/O"):
        cache_mod._enable_wal(Broken(), 5.0)
    assert len(calls) == 1
