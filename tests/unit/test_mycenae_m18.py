"""Mycenae M18: warm async calls read the cache as their synchronous twins do.

On a cached session ``load_async``, ``laps_async`` and the fastest-lap
coroutines never start the fetch pipeline (``tif1.async_fetch``); a partial
miss fetches only what is missing, and a bypassed cache stays bypassed.
One lap's telemetry does not import numpy into a polars process.
"""

from __future__ import annotations

import json
import subprocess
import sys
import types

import pandas as pd
import pytest

from tif1 import core
from tif1.cache import clear_lap_cache, get_cache

pytest.importorskip("polars")

GP = "Monaco%20Grand%20Prix"
PREFIX = f"2026/{GP}/Race/"
DRIVERS = {
    "drivers": [
        {"driver": "VER", "team": "Red Bull Racing", "dn": "1"},
        {"driver": "LEC", "team": "Ferrari", "dn": "16"},
    ]
}
SESSION_LAPTIMES = {
    "drv": ["VER", "VER", "LEC", "LEC"],
    "lap": [1, 2, 1, 2],
    "time": [80.5, 80.1, 81.0, 80.2],
    "del": [False, False, False, False],
    "team": ["Red Bull Racing"] * 2 + ["Ferrari"] * 2,
}
WEATHER = {"wT": [1.0, 61.0], "wAT": [20.5, 20.6], "wR": [False, True]}
RCM = {"time": ["2026-05-24T13:00:00"], "msg": ["GREEN LIGHT"], "cat": ["Flag"]}
TABLES = {
    "drivers.json": DRIVERS,
    "session_laptimes.json": SESSION_LAPTIMES,
    "weather.json": WEATHER,
    "rcm.json": RCM,
}


@pytest.fixture(autouse=True)
def _empty_lap_cache():
    clear_lap_cache()
    yield
    clear_lap_cache()


def _session(lib: str = "pandas", *, cached=tuple(TABLES)) -> core.Session:
    cache = get_cache()
    for path in cached:
        cache.set(PREFIX + path, TABLES[path])
    session = core.Session(2026, "Monaco Grand Prix", "Race", True, lib)
    session._memo.has_session_data = True
    return session


def _record_fetches(monkeypatch) -> list[list[str]]:
    calls: list[list[str]] = []

    async def fake(requests, **_kwargs):
        calls.append([request[3] for request in requests])
        return [TABLES.get(request[3]) for request in requests]

    monkeypatch.setattr(core, "fetch_multiple_async", fake)
    return calls


@pytest.mark.parametrize("lib", ["pandas", "polars"])
async def test_cached_load_async_starts_no_fetch(monkeypatch, lib):
    session = _session(lib)
    calls = _record_fetches(monkeypatch)
    await session.load_async(telemetry=False)
    assert calls == []
    assert len(session.laps) == 4
    assert len(session.weather) == 2
    assert len(session.race_control_messages) == 1


async def test_cached_tables_after_a_laps_tier_hit_start_no_fetch(monkeypatch):
    first = _session()
    await first.laps_async()  # writes the laps frame tier
    clear_lap_cache()
    session = _session()
    calls = _record_fetches(monkeypatch)
    await session.load_async(telemetry=False)
    assert calls == []
    assert session._session_tables_prefetched is True
    pd.testing.assert_frame_equal(pd.DataFrame(session.laps), pd.DataFrame(first.laps))


async def test_only_the_missing_session_tables_are_fetched(monkeypatch):
    session = _session(cached=("drivers.json", "weather.json"))
    session._requested_session_tables.update({"weather.json", "rcm.json"})
    calls = _record_fetches(monkeypatch)
    await session._prefetch_session_tables_async()
    assert calls == [["rcm.json"]]
    for path in ("drivers.json", "weather.json", "rcm.json"):
        assert session._get_local_payload(path) == TABLES[path]


async def test_a_cached_payload_that_is_no_driver_list_is_not_memoized(monkeypatch):
    session = _session(cached=())
    get_cache().set(PREFIX + "drivers.json", {"drivers": "nope"})
    calls = _record_fetches(monkeypatch)
    await session._prefetch_session_tables_async()
    assert calls == []
    assert session._get_local_payload("drivers.json") is None


async def test_a_partly_cached_laps_wave_is_fetched(monkeypatch):
    session = _session(cached=("drivers.json",))
    calls = _record_fetches(monkeypatch)
    laps = await session.laps_async()
    assert calls == [["drivers.json", "session_laptimes.json"]]
    assert len(laps) == 4


@pytest.mark.parametrize("bypass", ["ultra_cold", "ci_mode"])
async def test_a_bypassed_cache_is_not_read(monkeypatch, bypass):
    session = _session()
    calls = _record_fetches(monkeypatch)
    if bypass == "ultra_cold":
        monkeypatch.setattr(session, "_resolve_ultra_cold_mode", lambda _flag: True)
    else:
        real_get = core.config.get
        monkeypatch.setattr(
            core.config, "get", lambda key, default=None: key == "ci_mode" or real_get(key, default)
        )
    session._requested_session_tables.add("weather.json")
    await session._prefetch_session_tables_async()
    assert calls == [["weather.json", "drivers.json"]]


async def test_warm_fastest_laps_async_reads_the_cached_laptimes(monkeypatch):
    session = _session()
    calls = _record_fetches(monkeypatch)
    fastest = await session.get_fastest_laps_async()
    assert calls == []
    expected = _session().get_fastest_laps()
    pd.testing.assert_frame_equal(pd.DataFrame(fastest), pd.DataFrame(expected))


async def test_cached_per_driver_laptimes_start_no_fetch(monkeypatch):
    session = _session(cached=("drivers.json",))
    payload = {"lap": [1, 2], "time": [80.5, 80.1]}
    for code in ("VER", "LEC"):
        get_cache().set(f"{PREFIX}{code}/laptimes.json", payload)
    calls = _record_fetches(monkeypatch)
    monkeypatch.setattr(session, "_fetch_json", lambda _path: None)
    monkeypatch.delitem(TABLES, "session_laptimes.json")
    requests = [({"driver": code}, f"{code}/laptimes.json") for code in ("VER", "LEC")]
    results, _ = await session._fetch_laptime_payloads_async(requests, operation="test")
    assert calls == [["session_laptimes.json"]]  # not cached; the drivers' files are
    assert [result["lap"] for result in results] == [[1, 2], [1, 2]]


def _tel_payload() -> dict:
    return {
        "time": [0.0, 0.1, 0.2],
        "speed": [200.0, 201.5, 202.0],
        "gear": [7, 7, 8],
        "driver_ahead": ["None", "16", "16"],
        "distance_to_driver_ahead": [10.5, "None", 11.0],
    }


@pytest.mark.parametrize("unknown", [None, "lST", "lSD", "time"])
async def test_polars_fastest_lap_tel_async_matches_the_batch_built_frame(monkeypatch, unknown):
    from tif1.cache import Cache

    payload = _tel_payload()
    if unknown == "time":
        payload["time"][1] = None
    get_cache().set_telemetry(2026, GP, "Race", "VER", 2, payload)
    dates = [f"2026-05-24T13:0{minute}:00.500000" for minute in (3, 4, 3, 4)]
    laptimes = dict(SESSION_LAPTIMES, lST=[0.0, 80.5, 0.0, 81.0], lSD=dates)
    if unknown in ("lST", "lSD"):  # VER lap 2, the fastest lap
        laptimes[unknown] = [laptimes[unknown][0], None, *laptimes[unknown][2:]]
    monkeypatch.setitem(TABLES, "session_laptimes.json", laptimes)
    reference = _session("polars")
    ref = await reference._get_fastest_lap_reference_async()
    assert ref == ("VER", 2)
    _, _, tels = reference._fetch_telemetry_batch_from_refs([ref])
    expected = reference._assemble_telemetry_batch(tels)
    assert ("SessionTime" in expected.columns) == (unknown != "lST")

    session = _session("polars")
    calls = _record_fetches(monkeypatch)
    monkeypatch.setattr(
        Cache, "get_telemetry_batch", lambda *_a, **_k: pytest.fail("batch read of one lap")
    )
    tel = await session.get_fastest_lap_tel_async()
    assert calls == []
    assert type(tel) is type(expected)
    assert tel.schema == expected.schema
    assert tel.equals(expected)
    assert tel.session is session
    assert tel.driver is None
    assert await session.get_fastest_lap_tel_async() is tel


async def test_polars_fastest_lap_tel_async_fetches_an_uncached_lap(monkeypatch):
    session = _session("polars")
    calls = _record_fetches(monkeypatch)
    monkeypatch.setitem(TABLES, "VER/2_tel.json", {"tel": _tel_payload()})
    tel = await session.get_fastest_lap_tel_async()
    assert calls == [["VER/2_tel.json"]]
    assert tel["Speed"].to_list() == [200.0, 201.5, 202.0]


async def test_polars_fastest_lap_tel_async_is_empty_without_telemetry(monkeypatch):
    session = _session("polars")
    calls = _record_fetches(monkeypatch)
    tel = await session.get_fastest_lap_tel_async()
    assert calls == [["VER/2_tel.json"]]
    assert tel.height == 0


async def test_polars_fastest_lap_tel_async_is_empty_when_no_frame_is_built(monkeypatch):
    get_cache().set_telemetry(2026, GP, "Race", "VER", 2, _tel_payload())
    session = _session("polars")
    monkeypatch.setattr(core, "_create_telemetry_df", lambda *_a, **_k: None)
    tel = await session.get_fastest_lap_tel_async()
    assert tel is not None
    assert tel.height == 0


_LONE_LAP = r"""
import asyncio, json, sys
from tif1 import core

session = core.Session(2026, "Monaco Grand Prix", "Race", True, "polars")
tel = asyncio.run(session.get_fastest_lap_tel_async())
loaded = [name for name in ("numpy", "pandas", "tif1.async_fetch") if name in sys.modules]
print(json.dumps([loaded, tel["Speed"].to_list(), "SessionTime" in tel.columns]))
"""


def test_polars_fastest_lap_tel_async_imports_no_numpy():
    dates = [f"2026-05-24T13:0{minute}:00.500000" for minute in (3, 4, 3, 4)]
    cache = get_cache()
    cache.set(PREFIX + "drivers.json", DRIVERS)
    laptimes = dict(SESSION_LAPTIMES, lST=[0.0, 80.5, 0.0, 81.0], lSD=dates)
    cache.set(PREFIX + "session_laptimes.json", laptimes)
    cache.set_telemetry(2026, GP, "Race", "VER", 2, _tel_payload())
    cache.conn.commit()
    done = subprocess.run(
        [sys.executable, "-c", _LONE_LAP], capture_output=True, text=True, check=False
    )
    assert done.returncode == 0, done.stderr
    assert json.loads(done.stdout.splitlines()[-1]) == [[], [200.0, 201.5, 202.0], True]


@pytest.mark.parametrize("name", ["pandas", "numpy"])
def test_a_module_another_thread_is_importing_is_not_read(monkeypatch, name):
    # A notebook's preload thread lists the module before it has its classes.
    from tif1.core_utils import ergast_results, helpers
    from tif1.core_utils.lazy_import import is_pandas_frame, is_pandas_series

    frame = pd.DataFrame({"a": [1]})
    assert is_pandas_frame(frame)
    assert is_pandas_series(frame["a"])
    assert ergast_results._is_missing(pd.NaT)
    monkeypatch.setattr(helpers, "_TELEMETRY_CHANNEL_TYPES", None)
    monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    if name == "pandas":
        assert is_pandas_frame(object()) is False
        assert is_pandas_series(object()) is False
        assert ergast_results._is_missing("x") is False
        assert ergast_results._is_missing(float("nan")) is True
    else:
        assert helpers._telemetry_channel_types() == (list, helpers.DictionaryChannel)
        assert helpers._TELEMETRY_CHANNEL_TYPES is None
