"""Paros P9: the first laps load of a cold session reads its bundle without an event loop.

With ``session_bundle`` on, the laps wave is one download. ``Session.laps`` must
then give exactly what ``laps_async`` gives (frames, memo, cache rows) without
importing asyncio, and must leave every other case to ``laps_async``.

Offline: the bundle is served by an ``InMemoryTransport`` on the shared URL
loader, the per-file JSON by a stub of the niquests path.
"""

from __future__ import annotations

import random
import sys
import time
from concurrent.futures import Future
from typing import Any

import meteorjson as orjson
import pandas as pd
import pytest

from tif1 import async_fetch, core, session_bundle
from tif1.cache import _join_frame_writers, clear_lap_cache, get_cache
from tif1.config import get_config
from tif1.core_utils.session_bundle import BUNDLE_FILE, encode_bundle
from tif1.exceptions import InvalidDataError
from tif1.payload_loader import InMemoryTransport, PayloadLoader, get_url_loader

pl = pytest.importorskip("polars")

YEAR, GP, SESSION = 2026, "Monaco%20Grand%20Prix", "Race"
PREFIX = f"{YEAR}/{GP}/{SESSION}/"


def _driver_payload(rng: random.Random, n: int, drv: str, number: str, team: str) -> dict:
    return {
        "time": [rng.choice([95.1, 80.25, "None", 79.9]) for _ in range(n)],
        "lap": list(range(1, n + 1)),
        "compound": [rng.choice(["SOFT", "MEDIUM", "None"]) for _ in range(n)],
        "stint": [1] * n,
        "s1": [rng.choice(["None", 20.968, 21.5]) for _ in range(n)],
        "pos": [rng.choice([3, 4, 5]) for _ in range(n)],
        "status": [rng.choice(["1", "12", "4"]) for _ in range(n)],
        "pb": [rng.choice([True, False]) for _ in range(n)],
        "sesT": [500.0 + 80 * i for i in range(n)],
        "drv": [drv] * n,
        "dNum": [number] * n,
        "team": [team] * n,
        "lST": [420.0 + 80 * i for i in range(n)],
        "lSD": ["2026-06-07T13:03:11.904000000"] * n,
        "del": [False] * n,
    }


def _session_laptimes() -> dict[str, list]:
    rng = random.Random(9)
    ver = _driver_payload(rng, 4, "VER", "1", "Red Bull Racing")
    lec = _driver_payload(rng, 3, "LEC", "16", "Ferrari")
    return {key: ver[key] + lec[key] for key in ver}


FILES: dict[str, dict[str, Any]] = {
    "drivers.json": {
        "drivers": [
            {"driver": "VER", "team": "Red Bull Racing", "dn": "1"},
            {"driver": "LEC", "team": "Ferrari", "dn": "16"},
        ]
    },
    "session_laptimes.json": _session_laptimes(),
    "session_info.json": {"t0_date": "2026-06-07T13:03:01.000000Z"},
    "weather.json": {"wT": [0.0, 60.0], "wAT": [29.1, 29.3]},
    "rcm.json": {"time": ["2026-06-07T13:00:00"], "msg": ["GREEN LIGHT"]},
}


def _bundle(*, absent: tuple[str, ...] = (), **replace: bytes) -> bytes:
    entries = {name: orjson.dumps(body) for name, body in FILES.items() if name not in absent}
    entries.update({f"{name}.json": body for name, body in replace.items()})
    return encode_bundle(entries, absent=absent, built_at=time.time(), level=3)


class _Response:
    def __init__(self, status_code: int, body: bytes) -> None:
        self.status_code = status_code
        self.content = body
        self.headers: dict[str, str] = {}

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise RuntimeError(self.status_code)


class _Stub:
    """The bundle over an InMemoryTransport, the per-file JSON over a fake niquests path."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, bundle: bytes | None) -> None:
        self.json_urls: list[str] = []
        files = {} if bundle is None else {f"{GP}/{SESSION}/{BUNDLE_FILE}": bundle}
        self.transport = InMemoryTransport(files)
        monkeypatch.setattr(get_url_loader(), "transport", self.transport)
        monkeypatch.setattr(async_fetch, "_get_async_session", lambda: object())

        def get_resolved(_client: Any, url: str, _timeout: Any) -> _Response:
            self.json_urls.append(url)
            name = url.rsplit("/", 1)[1]
            if name not in FILES:
                return _Response(404, b"")
            return _Response(200, orjson.dumps(FILES[name]))

        monkeypatch.setattr(async_fetch, "_get_resolved", get_resolved)
        config = get_config()._config
        monkeypatch.setitem(config, "offline_mode", False)
        monkeypatch.setitem(config, "session_bundle", True)
        monkeypatch.setitem(config, "cdn_hedge", False)

    @property
    def bundle_urls(self) -> list[str]:
        return [url for url in self.transport.calls if url.endswith(BUNDLE_FILE)]


@pytest.fixture(autouse=True)
def _forget_bundles():
    session_bundle.reset()
    clear_lap_cache()
    yield
    session_bundle.reset()
    clear_lap_cache()


def _cold_session(lib: str, *, load_tables: bool = False) -> core.Session:
    session = core.Session(YEAR, "Monaco Grand Prix", SESSION, True, lib)
    session._memo.has_session_data = False
    if load_tables:  # what load() asks for before it reads the laps
        session._requested_session_tables.update({"weather.json", "rcm.json"})
    return session


def _forget_first_run() -> None:
    """A new process on an empty cache, as far as the laps load can tell."""
    _join_frame_writers()
    cache = get_cache()
    for table in ("laps_frames", "laps_frames_pl"):
        cache.conn.execute(f"DELETE FROM {table}")
    cache.conn.commit()
    session_bundle.reset()
    clear_lap_cache()


def _assert_same_laps(lib: str, ref: Any, got: Any) -> None:
    if lib == "polars":
        assert got.schema == ref.schema
        assert got.base_class_view.equals(ref.base_class_view, null_equal=True)
        return
    ref, got = pd.DataFrame(ref), pd.DataFrame(got)
    assert list(ref.columns) == list(got.columns)
    assert ref.dtypes.equals(got.dtypes)
    assert ref.index.equals(got.index)
    assert ref.equals(got)


@pytest.mark.parametrize("ultra_cold", [True, False], ids=["ultra-cold", "validated"])
@pytest.mark.parametrize("load_tables", [False, True], ids=["laps", "load"])
@pytest.mark.parametrize("lib", ["pandas", "polars"])
def test_cold_laps_read_the_bundle_without_an_event_loop(monkeypatch, lib, load_tables, ultra_cold):
    stub = _Stub(monkeypatch, _bundle())
    monkeypatch.setitem(get_config()._config, "ultra_cold_start", ultra_cold)
    session = _cold_session(lib, load_tables=load_tables)
    with monkeypatch.context() as patched:
        patched.setattr(
            core,
            "_run_coroutine_sync",
            lambda *_a, **_k: pytest.fail("a bundle's laps load must not run a coroutine"),
        )
        patched.delitem(sys.modules, "asyncio", raising=False)
        laps = session.laps
        assert "asyncio" not in sys.modules
    assert laps.session is session
    assert len(laps) == 7
    assert session._session_tables_prefetched
    assert len(stub.bundle_urls) == 1
    assert stub.json_urls == []
    wave = ["drivers.json", "session_laptimes.json"]
    wave += ["weather.json", "rcm.json"] if load_tables else []
    memo = {name: session._get_local_payload(name) for name in FILES}
    assert {name for name, payload in memo.items() if payload is not None} == set(wave)

    # The bundle's writer fills the cache whichever path read it.
    _join_frame_writers()
    cache = get_cache()
    assert all(cache.get(PREFIX + name) == body for name, body in FILES.items())
    assert cache.get_laps_frame(YEAR, GP, SESSION, lib=lib) is not None

    # The same load through laps_async (the path before Paros P9).
    _forget_first_run()
    monkeypatch.setattr(core.Session, "_laps_from_session_bundle", lambda _self: None)
    reference = _cold_session(lib, load_tables=load_tables)
    ref = reference.laps
    _assert_same_laps(lib, ref, laps)
    for name in FILES:
        assert reference._get_local_payload(name) == memo[name], name
    assert reference._session_tables_prefetched
    assert reference._memo.has_session_data == session._memo.has_session_data
    assert reference.drivers == session.drivers


def _unusable(case: str) -> bytes | None:
    if case == "no-bundle":
        return None
    if case == "absent":
        return _bundle(absent=("drivers.json",))
    if case == "not-json":
        return _bundle(session_laptimes=b"{broken")
    if case == "not-an-object":
        return _bundle(drivers=b"[1, 2]")
    return _bundle()


@pytest.mark.parametrize(
    "case",
    ["no-bundle", "absent", "not-json", "not-an-object", "invalid", "off", "cached", "offline"],
)
def test_anything_else_is_left_to_laps_async(monkeypatch, case):
    _Stub(monkeypatch, _unusable(case))
    config = get_config()._config
    session = _cold_session("pandas")
    if case == "invalid":
        # Validation runs only when the session is not ultra-cold.
        monkeypatch.setitem(config, "ultra_cold_start", False)

        def refuse(path: str, data: dict[str, Any]) -> dict[str, Any]:
            if path == "session_laptimes.json":
                raise InvalidDataError(reason="refused")
            return data

        monkeypatch.setattr(PayloadLoader, "_validate_payload", staticmethod(refuse))
    elif case == "off":
        monkeypatch.setitem(config, "session_bundle", False)
    elif case == "cached":
        session._memo.has_session_data = True
    elif case == "offline":
        monkeypatch.setitem(config, "offline_mode", True)
    assert session._laps_from_session_bundle() is None
    assert all(session._get_local_payload(name) is None for name in FILES)  # nothing memoized
    assert not session._session_tables_prefetched


def test_a_session_without_a_bundle_loads_its_laps_from_the_files(monkeypatch):
    stub = _Stub(monkeypatch, _bundle())
    with_bundle = _cold_session("pandas").laps
    _forget_first_run()

    stub = _Stub(monkeypatch, None)
    session = _cold_session("pandas")
    laps = session.laps
    assert len(stub.bundle_urls) == 1  # the 404 of the primary CDN decides
    assert sorted(url.rsplit("/", 1)[1] for url in stub.json_urls) == [
        "drivers.json",
        "session_laptimes.json",
    ]
    _assert_same_laps("pandas", with_bundle, laps)


def test_bundles_off_never_reach_the_reader(monkeypatch):
    """Today's CDN: one dictionary lookup, no import of the bundle reader for the laps."""
    stub = _Stub(monkeypatch, _bundle())
    monkeypatch.setitem(get_config()._config, "session_bundle", False)
    monkeypatch.setattr(
        core.Session,
        "_laps_from_session_bundle",
        lambda _self: pytest.fail("bundles are off"),
    )
    laps = _cold_session("pandas").laps
    assert len(laps) == 7
    assert stub.bundle_urls == []


@pytest.mark.parametrize("columnar", [True, False], ids=["files", "no-files"])
def test_a_lazy_wave_starts_all_of_its_files_before_its_laps(monkeypatch, columnar):
    """The stream sends one lap per call: without this, a lap started its file only once it had a slot."""
    from tif1.core_utils import json_utils
    from tif1.core_utils.constants import columnar_chunk_first_lap

    config = get_config()._config
    monkeypatch.setitem(config, "offline_mode", False)
    monkeypatch.setitem(config, "telemetry_columnar", columnar)
    monkeypatch.setattr(json_utils, "native_columnar_decoder_available", lambda: True)
    started: list[tuple[str, int, bool, bool]] = []

    def file_future(_year, _gp, _session, driver, lap, *, start, use_cache):
        started.append((driver, columnar_chunk_first_lap(lap), start, use_cache))

    monkeypatch.setattr(async_fetch, "_driver_file_future", file_future)
    session = core.Session(2025, "Bahrain Grand Prix", "Race", lib="pandas")
    refs = [("VER", lap) for lap in range(1, 31)]
    requests = [(2025, session.gp, session.session, f"VER/{lap}_tel.json") for _d, lap in refs]
    monkeypatch.setattr(
        session, "_fetch_telemetry_batch_from_refs", lambda _refs, **_kw: (requests, refs, [])
    )
    monkeypatch.setattr(session, "_should_skip_telemetry_fetch", lambda _driver: False)
    monkeypatch.setattr(session, "_queue_lazy_lookahead", lambda *_args: None)
    seen: list[list[tuple[str, int, bool, bool]]] = []

    class _Stream:
        def request(self, items):
            seen.append(list(started))
            assert [request for _ref, request in items] == requests
            done = [Future() for _ in items]
            for future in done:
                future.set_result(None)
            return done

    session._lazy_stream_writes = []
    assert session._stream_telemetry_payloads(_Stream(), refs, refs, ultra_cold=True) == []
    expected = [("VER", first, True, False) for first in (1, 11, 21)] if columnar else []
    assert seen == [expected]
