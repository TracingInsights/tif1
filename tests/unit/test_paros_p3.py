"""Paros P3: a columnar wave stores the file bodies; the payload tier reads the laps from them."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

import meteorjson as orjson
import pandas as pd
import polars as pl
import pytest

from tif1 import async_fetch
from tif1 import cache as cache_module
from tif1.config import get_config
from tif1.core_utils import json_utils
from tif1.core_utils.helpers import _create_telemetry_df
from tif1.core_utils.json_utils import decode_telemetry_payload

from .test_columnar_telemetry import (
    GP,
    SESSION,
    YEAR,
    _assert_same_tel,
    _files_for,
    _payload,
    _Stub,
)


@pytest.fixture(autouse=True)
def _forget_files(monkeypatch):
    monkeypatch.setitem(get_config()._config, "ci_mode", False)
    async_fetch.reset_driver_files()
    yield
    async_fetch.reset_driver_files()


def _expected(driver: str, lap: int) -> dict[str, Any]:
    return decode_telemetry_payload(orjson.dumps(_payload(driver, lap)))["tel"]


def _same_row_values(driver: str, lap: int, actual: dict[str, Any]) -> None:
    """A lap read from a payload row: the values of the file's lap (a small row decodes to lists)."""

    def listed(value: Any) -> Any:
        return value.tolist() if hasattr(value, "tolist") else value

    expected = _expected(driver, lap)
    assert list(actual) == list(expected)
    for key, value in expected.items():
        assert listed(actual[key]) == listed(value), key


def _count(table: str) -> int:
    cache = cache_module.get_cache()
    cache.flush()
    assert cache.conn is not None
    return cache.conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def _next_process() -> cache_module.Cache:
    """The cache as a later process opens it: the rows on disk, empty memory tiers."""
    current = cache_module.get_cache()
    current.close()
    cache_module._cache = None
    return cache_module.get_cache()


@pytest.mark.parametrize("deferred", [True, False], ids=["streamed", "inline"])
def test_a_wave_stores_the_file_bodies_and_no_lap_rows(monkeypatch, deferred):
    files = _files_for("VER", range(1, 13))
    stub = _Stub(monkeypatch, files=files)
    refs = [("VER", lap) for lap in range(1, 13)]
    results = stub.fetch(refs, write_cache=True, defer_telemetry_writes=deferred)
    for (driver, lap), result in zip(refs, results, strict=True):
        _assert_same_tel(_expected(driver, lap), result["tel"])
    assert stub.json_urls == []
    assert _count("telemetry_cache") == 0
    cache = cache_module.get_cache()
    assert cache.conn is not None
    rows = cache.conn.execute(
        "SELECT year, gp, session, driver, first_lap, body FROM telemetry_files ORDER BY first_lap"
    ).fetchall()
    assert rows == [
        (YEAR, GP, SESSION, "VER", 1, files[f"{GP}/{SESSION}/VER/tel.v3.1.bin"]),
        (YEAR, GP, SESSION, "VER", 11, files[f"{GP}/{SESSION}/VER/tel.v3.11.bin"]),
    ]

    later = _next_process()
    assert later.has_session_data(YEAR, GP, SESSION)
    for driver, lap in refs:
        found = later.get_telemetry(YEAR, GP, SESSION, driver, lap)
        _assert_same_tel(_expected(driver, lap), found)
    batch = _next_process().get_telemetry_batch(YEAR, GP, SESSION, [*refs, ("VER", 13)])
    assert sorted(batch) == refs
    for (driver, lap), tel in batch.items():
        _assert_same_tel(_expected(driver, lap), tel)


def test_the_lazy_stream_list_gets_one_body_per_file(monkeypatch):
    files = _files_for("VER", range(1, 13))
    stub = _Stub(monkeypatch, files=files)
    writes: list[tuple[Any, ...]] = []
    stub.fetch([("VER", lap) for lap in range(1, 13)], write_cache=True, telemetry_writes=writes)
    assert sorted(row[:5] for row in writes) == [
        (YEAR, GP, SESSION, "VER", 1),
        (YEAR, GP, SESSION, "VER", 11),
    ]
    assert {type(row[5]) for row in writes} == {bytes}
    async_fetch.schedule_telemetry_writes(writes)
    assert _count("telemetry_files") == 2
    assert _count("telemetry_cache") == 0


def test_a_lap_the_file_lacks_keeps_its_own_row(monkeypatch):
    stub = _Stub(monkeypatch, files=_files_for("VER", range(1, 3)))
    stub.fetch([("VER", 1), ("VER", 2), ("VER", 3)], write_cache=True, defer_telemetry_writes=True)
    assert _count("telemetry_files") == 1
    cache = cache_module.get_cache()
    assert cache.conn is not None
    assert cache.conn.execute("SELECT driver, lap FROM telemetry_cache").fetchall() == [("VER", 3)]
    later = _next_process()
    for lap in (1, 2):
        _assert_same_tel(_expected("VER", lap), later.get_telemetry(YEAR, GP, SESSION, "VER", lap))
    _same_row_values("VER", 3, later.get_telemetry(YEAR, GP, SESSION, "VER", 3))


def test_laps_fetched_as_json_are_written_as_rows(monkeypatch):
    stub = _Stub(monkeypatch, files={})
    stub.fetch([("VER", 1), ("VER", 2)], write_cache=True, defer_telemetry_writes=True)
    assert _count("telemetry_cache") == 2
    assert _count("telemetry_files") == 0


def test_a_batch_reads_lap_rows_and_several_files(monkeypatch):
    drivers = ("VER", "HAM", "NOR", "PIA", "LEC")
    files: dict[str, bytes] = {}
    for driver in drivers:
        files.update(_files_for(driver, range(1, 13)))
    stub = _Stub(monkeypatch, files=files)
    refs = [(driver, lap) for driver in drivers for lap in range(1, 13)]
    stub.fetch(refs, write_cache=True, defer_telemetry_writes=True)
    cache = cache_module.get_cache()
    row = {"time": [0.0, 1.0], "speed": [1.0, 2.0], "dataKey": "a row of its own"}
    cache.set_telemetry(YEAR, GP, SESSION, "VER", 2, row)
    cache.set_telemetry(YEAR, GP, SESSION, "SAI", 1, row)
    batch = _next_process().get_telemetry_batch(YEAR, GP, SESSION, [*refs, ("SAI", 1), ("SAI", 2)])
    assert sorted(batch) == sorted([*refs, ("SAI", 1)])
    for (driver, lap), tel in batch.items():
        if (driver, lap) in {("VER", 2), ("SAI", 1)}:  # the lap's own row wins
            assert tel["dataKey"] == "a row of its own"
        else:
            _assert_same_tel(_expected(driver, lap), tel)
    assert _next_process().get_telemetry(YEAR, GP, SESSION, "VER", 2)["dataKey"] == row["dataKey"]


def test_a_damaged_body_is_a_miss_and_the_next_wave_replaces_it(monkeypatch):
    files = _files_for("VER", range(1, 3))
    cache = cache_module.get_cache()
    cache.set_telemetry_file(YEAR, GP, SESSION, "VER", 1, b"TIF1TEL\x02 not a file")
    later = _next_process()
    assert later.get_telemetry(YEAR, GP, SESSION, "VER", 1) is None
    assert later.get_telemetry_batch(YEAR, GP, SESSION, [("VER", 1), ("VER", 2)]) == {}
    stub = _Stub(monkeypatch, files=files)
    stub.fetch([("VER", 1), ("VER", 2)], write_cache=True, defer_telemetry_writes=True)
    later = _next_process()
    _assert_same_tel(_expected("VER", 2), later.get_telemetry(YEAR, GP, SESSION, "VER", 2))


def test_the_numpy_twins_decode_a_stored_body(monkeypatch):
    stub = _Stub(monkeypatch, files=_files_for("VER", range(1, 3)))
    stub.fetch([("VER", 1), ("VER", 2)], write_cache=True, defer_telemetry_writes=True)
    later = _next_process()
    for name in [name for name in dir(json_utils) if name.startswith("NATIVE_TEL_")]:
        monkeypatch.setattr(json_utils, name, None)
    _assert_same_tel(_expected("VER", 1), later.get_telemetry(YEAR, GP, SESSION, "VER", 1))
    batch = _next_process().get_telemetry_batch(YEAR, GP, SESSION, [("VER", 2)])
    _assert_same_tel(_expected("VER", 2), batch["VER", 2])


@pytest.mark.parametrize("lib", ["pandas", "polars"])
def test_frames_from_a_stored_body_equal_the_frames_from_a_lap_row(monkeypatch, lib):
    stub = _Stub(monkeypatch, files=_files_for("VER", range(1, 3)))
    stub.fetch([("VER", 1), ("VER", 2)], write_cache=True, defer_telemetry_writes=True)
    from_file = _next_process().get_telemetry(YEAR, GP, SESSION, "VER", 2)
    cache = cache_module.get_cache()
    cache.set_telemetry(YEAR, GP, SESSION, "HAM", 2, _payload("VER", 2)["tel"])
    from_row = _next_process().get_telemetry(YEAR, GP, SESSION, "HAM", 2)
    actual = _create_telemetry_df(from_file, "VER", 2, lib)
    expected = _create_telemetry_df(from_row, "VER", 2, lib)
    if lib == "pandas":
        pd.testing.assert_frame_equal(actual, expected, check_exact=True)
    else:
        assert isinstance(actual, pl.DataFrame)
        assert isinstance(expected, pl.DataFrame)
        assert actual.schema == expected.schema
        assert actual.equals(expected)


@pytest.mark.parametrize("scope", ["clear", "telemetry", "json", "memory"])
def test_clear_and_invalidate_treat_the_files_as_telemetry(monkeypatch, scope):
    stub = _Stub(monkeypatch, files=_files_for("VER", range(1, 3)))
    stub.fetch([("VER", 1), ("VER", 2)], write_cache=True, defer_telemetry_writes=True)
    cache = cache_module.get_cache()
    if scope == "clear":
        cache.clear()
    else:
        cache.invalidate(scope)
    kept = scope in ("json", "memory")
    assert _count("telemetry_files") == (1 if kept else 0)
    found = cache.get_telemetry(YEAR, GP, SESSION, "VER", 1)
    assert (found is not None) is kept
    assert cache.has_session_data(YEAR, GP, SESSION) is kept


def test_a_cache_of_an_earlier_release_gains_the_table_and_keeps_its_rows():
    cache = cache_module.get_cache()
    cache.set_telemetry(YEAR, GP, SESSION, "VER", 1, _payload("VER", 1)["tel"])
    path = Path(cache.db_path)
    cache.close()
    cache_module._cache = None
    with sqlite3.connect(path) as conn:
        conn.execute("DROP TABLE telemetry_files")
    later = cache_module.get_cache()
    _same_row_values("VER", 1, later.get_telemetry(YEAR, GP, SESSION, "VER", 1))
    assert later.get_telemetry(YEAR, GP, SESSION, "VER", 2) is None
    assert _count("telemetry_files") == 0


def test_a_read_only_cache_or_no_connection_stores_nothing():
    cache = cache_module.get_cache()
    cache.read_only = True
    cache.set_telemetry_file(YEAR, GP, SESSION, "VER", 1, b"body")
    cache.read_only = False
    assert _count("telemetry_files") == 0


def test_a_file_queued_before_a_clear_stores_its_later_laps(monkeypatch):
    stub = _Stub(monkeypatch, files=_files_for("VER", range(1, 3)))
    stub.fetch([("VER", 1)], write_cache=True, driver_files=True)
    assert _count("telemetry_files") == 1
    cache_module.get_cache().clear()
    stub.fetch([("VER", 2)], write_cache=True)  # joins the file this process decoded
    later = _next_process()
    _same_row_values("VER", 2, later.get_telemetry(YEAR, GP, SESSION, "VER", 2))
    assert later.get_telemetry(YEAR, GP, SESSION, "VER", 1) is None


def test_keep_lap_rows_writes_rows_for_laps_only_a_file_holds(monkeypatch):
    stub = _Stub(monkeypatch, files=_files_for("VER", range(1, 13)))
    refs = [("VER", lap) for lap in range(1, 13)]
    stub.fetch(refs, write_cache=True, defer_telemetry_writes=True)
    assert async_fetch.stored_file_bodies(YEAR, GP, SESSION)
    assert not async_fetch.stored_file_bodies(YEAR, GP, "Qualifying")
    cache = cache_module.get_cache()
    cache.flush()
    assert cache.get_telemetry_row(YEAR, GP, SESSION, "VER", 12) is None
    written = cache.keep_lap_rows(YEAR, GP, SESSION, [("VER", 12), ("VER", 3), ("HAM", 1)])
    assert written == 2
    assert cache.keep_lap_rows(YEAR, GP, SESSION, [("VER", 12)]) == 0  # the row exists now
    later = _next_process()
    for lap in (3, 12):
        _same_row_values("VER", lap, later.get_telemetry_row(YEAR, GP, SESSION, "VER", lap))
    assert later.get_telemetry_row(YEAR, GP, SESSION, "VER", 4) is None
    _assert_same_tel(_expected("VER", 4), later.get_telemetry(YEAR, GP, SESSION, "VER", 4))


def test_a_laps_own_row_wins_after_a_neighbour_was_read_from_the_file(monkeypatch):
    stub = _Stub(monkeypatch, files=_files_for("VER", range(1, 4)))
    stub.fetch([("VER", lap) for lap in (1, 2, 3)], write_cache=True)
    row = {"time": [0.0, 1.0], "speed": [1.0, 2.0], "dataKey": "a row of its own"}
    cache_module.get_cache().set_telemetry(YEAR, GP, SESSION, "VER", 2, row)
    cache = _next_process()
    _assert_same_tel(_expected("VER", 1), cache.get_telemetry(YEAR, GP, SESSION, "VER", 1))
    assert cache.get_telemetry(YEAR, GP, SESSION, "VER", 2)["dataKey"] == row["dataKey"]


def test_a_batch_starts_the_files_of_the_published_sessions_only(monkeypatch):
    started: list[tuple[str, int]] = []
    monkeypatch.setattr(
        async_fetch, "_columnar_enabled", lambda _config, _validate, of: of[2] == "Race"
    )
    monkeypatch.setattr(
        async_fetch,
        "_driver_file_future",
        lambda _year, _gp, session, _driver, lap, **_kwargs: started.append((session, lap)),
    )
    requests = [
        (YEAR, GP, session, f"VER/{lap}_tel.json")
        for session in ("Qualifying", "Race")
        for lap in (1, 2)
    ]
    async_fetch._start_wave_driver_files(requests, [True] * 4, True, False)
    assert started == [("Race", 1)]
