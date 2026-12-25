"""Paros P4: the columnar telemetry files over the stdlib connections, in a pool of their own."""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from typing import Any

import pytest

from tif1 import async_fetch, first_wave, http_session, payload_loader
from tif1.config import get_config
from tif1.exceptions import DataNotFoundError, NetworkError

from .test_columnar_telemetry import GP, SESSION, _files_for, _payload, _same_payload, _Stub
from .test_first_wave import _FAKE_NIQUESTS, _FakeServer, _url

FILE = b"TIF1TEL\x02binary"


@pytest.fixture
def cdn(monkeypatch):
    """A fake CDN behind the stdlib client; no niquests session, warm-ups recorded."""
    first_wave.reset()
    fake = _FakeServer({"drivers.json": (200, b"{}", {}), "tel.v3.1.bin": (200, FILE, {})})
    fake.warm_ups = []
    monkeypatch.setattr(first_wave, "_connection_factory", fake.factory)
    monkeypatch.setattr(first_wave, "_tls_context", lambda: "tls-context")
    monkeypatch.setattr(http_session, "warm_connections", lambda *a, **_k: fake.warm_ups.append(a))
    monkeypatch.setattr(http_session, "_shared_session", None)
    monkeypatch.setattr(http_session, "_warmups", [])
    yield fake
    first_wave.reset()


@pytest.fixture
def file_pool(monkeypatch):
    """A fresh file pool for the test (the setting is read when the pool is built)."""
    async_fetch.reset_driver_files()
    monkeypatch.setattr(async_fetch, "_file_executor", None)
    yield
    pool = async_fetch._file_executor
    if pool is not None:
        pool.shutdown(wait=True)
    async_fetch.reset_driver_files()


def _forbid_niquests(monkeypatch) -> None:
    def refuse() -> Any:
        raise AssertionError("niquests must not be imported")

    monkeypatch.setattr(payload_loader, "_import_niquests", refuse)


class _Response:
    def __init__(self, status_code: int, content: Any = b"") -> None:
        self.status_code = status_code
        self.content = content

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise _FAKE_NIQUESTS.RequestException(self.status_code)


class _Niquests:
    """A fake niquests session that answers every URL alike."""

    def __init__(self, monkeypatch, response: _Response) -> None:
        self.urls: list[str] = []
        self.response = response
        monkeypatch.setattr(payload_loader, "_import_niquests", lambda: _FAKE_NIQUESTS)
        monkeypatch.setattr(http_session, "get_session", lambda: self)

    def get(self, url: str, timeout: Any) -> _Response:  # noqa: ARG002
        self.urls.append(url)
        return self.response


def _file_url(name: str = "tel.v3.1.bin") -> str:
    return _url(f"VER/{name}")


def _wave(cdn) -> None:
    url = _url("drivers.json")
    first_wave.start([url], timeout=5)
    assert first_wave.take(url) is not None


# -- the transport ---------------------------------------------------------------


def test_files_never_start_the_niquests_warm_up(cdn, monkeypatch):
    _wave(cdn)
    monkeypatch.setattr(first_wave, "BRIDGE_WARM_AFTER", 1)
    _forbid_niquests(monkeypatch)
    transport = payload_loader.NiquestsTransport()
    for _ in range(5):
        assert transport.get_bytes(_file_url()) == FILE
    assert first_wave._bridged == 0
    time.sleep(0.05)
    assert cdn.warm_ups == []
    assert not first_wave._warm_started
    # One kept-alive connection served the wave's file and the five requests.
    assert len(cdn.connections) == 1
    assert len(cdn.requests) == 6


def test_a_process_without_a_wave_builds_the_client_for_its_files(cdn, monkeypatch):
    monkeypatch.setattr(first_wave, "_on_demand", True)
    monkeypatch.setitem(get_config()._config, "cdn_first_wave", True)
    _forbid_niquests(monkeypatch)
    assert not first_wave.has_client()
    transport = payload_loader.NiquestsTransport()
    assert transport.get_bytes(_file_url()) == FILE
    with pytest.raises(DataNotFoundError):
        transport.get_bytes(_file_url("tel.v3.11.bin"))  # a 404 there is final
    assert not first_wave.has_client()  # no wave: the telemetry bridge stays shut
    assert not first_wave.bridge_open()
    assert cdn.warm_ups == []


@pytest.mark.parametrize("reason", ["switch", "unit_suite", "no_trust_store"])
def test_without_the_stdlib_client_files_go_to_niquests(cdn, monkeypatch, reason):
    monkeypatch.setattr(first_wave, "_on_demand", reason != "unit_suite")
    monkeypatch.setitem(get_config()._config, "cdn_first_wave", reason != "switch")
    if reason == "no_trust_store":
        monkeypatch.setattr(first_wave, "_tls_context", lambda: None)
    niquests = _Niquests(monkeypatch, _Response(200, b"from niquests"))
    assert payload_loader.NiquestsTransport().get_bytes(_file_url()) == b"from niquests"
    assert niquests.urls == [_file_url()]
    assert cdn.requests == []


def test_files_go_to_niquests_once_it_is_warm(cdn, monkeypatch):
    _wave(cdn)
    niquests = _Niquests(monkeypatch, _Response(200, b"from niquests"))
    connecting = threading.Event()
    monkeypatch.setattr(http_session, "_shared_session", niquests)
    monkeypatch.setattr(http_session, "_warmups", [connecting])
    transport = payload_loader.NiquestsTransport()
    assert first_wave.files_open()  # still connecting
    connecting.set()
    assert not first_wave.files_open()
    assert transport.get_bytes(_file_url()) == b"from niquests"
    assert niquests.urls == [_file_url()]
    assert len(cdn.requests) == 1  # drivers.json only


@pytest.mark.parametrize(
    "route",
    [
        (403, b"forbidden", {}),
        (500, b"", {}),
        (301, b"", {"Location": "https://elsewhere/"}),
        (200, b"\x00\x01", {"Content-Encoding": "br"}),
        TimeoutError("read timed out"),
    ],
)
def test_anything_but_a_200_or_a_404_is_asked_again_on_niquests(cdn, monkeypatch, route):
    _wave(cdn)
    cdn.routes["tel.v3.1.bin"] = route
    niquests = _Niquests(monkeypatch, _Response(403))
    with pytest.raises(NetworkError) as refused:
        payload_loader.NiquestsTransport().get_bytes(_file_url())
    assert refused.value.context.get("status_code") == 403  # the mirrors follow
    assert niquests.urls == [_file_url()]
    niquests.response = _Response(200, FILE)
    assert payload_loader.NiquestsTransport().get_bytes(_file_url()) == FILE


def test_a_stale_kept_alive_connection_is_replaced_once(cdn, monkeypatch):
    _wave(cdn)
    _forbid_niquests(monkeypatch)
    cdn.connections[0].fail_next = True  # the server closed it meanwhile
    assert payload_loader.NiquestsTransport().get_bytes(_file_url()) == FILE
    assert len(cdn.connections) == 2


# -- the pool --------------------------------------------------------------------


def _slow_files(stub: _Stub, files: dict[str, bytes], delay: float = 0.02) -> SimpleNamespace:
    """Serve ``files`` slowly through the stub and record how many requests overlap."""
    seen = SimpleNamespace(now=0, peak=0, threads=set(), lock=threading.Lock())

    def serve(url: str) -> bytes:
        with seen.lock:
            seen.now += 1
            seen.peak = max(seen.peak, seen.now)
            seen.threads.add(threading.current_thread().name)
        time.sleep(delay)
        with seen.lock:
            seen.now -= 1
        for key, blob in files.items():
            if key in url:
                return blob
        raise DataNotFoundError(url=url)

    stub.transport.default = serve
    return seen


def test_the_file_pool_bounds_the_parallel_downloads(monkeypatch, file_pool):
    drivers = ("VER", "HAM", "LEC")
    files: dict[str, bytes] = {}
    for driver in drivers:
        files.update(_files_for(driver, range(1, 31)))
    stub = _Stub(monkeypatch, files={})
    monkeypatch.setitem(get_config()._config, "telemetry_prefetch_max_concurrent_requests", 2)
    seen = _slow_files(stub, files)
    refs = [(driver, lap) for driver in drivers for lap in range(1, 31)]
    results = stub.fetch(refs)
    for (driver, lap), result in zip(refs, results, strict=True):
        _same_payload(_payload(driver, lap), result)
    assert len(stub.file_urls) == 9
    assert stub.json_urls == []
    assert 1 <= seen.peak <= 2
    assert len(seen.threads) <= 2
    assert all(name.startswith("tif1-tel-file") for name in seen.threads)


def test_downloads_do_not_occupy_the_fetch_pool(monkeypatch, file_pool):
    """The lap requests read the cache through the fetch pool while the files download."""
    stub = _Stub(monkeypatch, files={})
    release = threading.Event()
    blob = _files_for("VER", range(1, 3))[f"{GP}/{SESSION}/VER/tel.v3.1.bin"]

    def held(_url: str) -> bytes:
        assert release.wait(5)
        return blob

    stub.transport.default = held
    fetch_pool = ThreadPoolExecutor(1)
    monkeypatch.setattr(async_fetch, "_executor", fetch_pool)
    future = async_fetch._driver_file_future(
        2025, GP, SESSION, "VER", 1, start=True, use_cache=False
    )
    try:
        assert async_fetch._get_executor().submit(lambda: 7).result(2) == 7
        assert not future.done()
    finally:
        release.set()
        fetch_pool.shutdown(wait=True)
    assert sorted(future.result(5)) == [1, 2]


def test_files_queued_behind_a_404_are_not_requested(monkeypatch, file_pool):
    stub = _Stub(monkeypatch, files={})
    monkeypatch.setitem(get_config()._config, "telemetry_prefetch_max_concurrent_requests", 1)
    seen = _slow_files(stub, {})
    refs = [(driver, lap) for driver in ("VER", "HAM") for lap in range(1, 31)]
    results = stub.fetch(refs)
    for (driver, lap), result in zip(refs, results, strict=True):
        _same_payload(_payload(driver, lap), result)
    assert len(stub.file_urls) == 1  # six files were started, one asked the CDN
    assert seen.peak == 1
    assert len(stub.json_urls) == len(refs)


def test_cleanup_and_fork_forget_the_file_pool(monkeypatch, file_pool):
    stub = _Stub(monkeypatch, files=_files_for("VER", range(1, 3)))
    stub.fetch([("VER", 1), ("VER", 2)])
    pool = async_fetch._file_executor
    assert pool is not None
    for name in (
        "_async_session",
        "_cleanup_lock",
        "_driver_files_lock",
        "_executor",
        "_executor_lock",
        "_json_parse_executor",
        "_json_parse_executor_lock",
    ):
        monkeypatch.setattr(async_fetch, name, getattr(async_fetch, name))
    async_fetch._after_fork_in_child()
    assert async_fetch._file_executor is None
    monkeypatch.setattr(async_fetch, "_file_executor", pool)
    monkeypatch.setattr(async_fetch, "_executor", None)
    async_fetch.close_executor()
    assert async_fetch._file_executor is None
    with pytest.raises(RuntimeError):
        pool.submit(lambda: None)  # shut down


# -- the lazy stream -------------------------------------------------------------


def test_a_stream_wave_starts_its_files_up_front(monkeypatch):
    """The stream starts a lap per free slot; the wave's files must not wait for that."""
    from concurrent.futures import Future

    from tif1 import core

    started: list[tuple[Any, ...]] = []
    monkeypatch.setattr(async_fetch, "_start_wave_driver_files", lambda *args: started.append(args))
    refs = [("VER", lap) for lap in (1, 2, 11)]
    requests = [(2025, GP, SESSION, f"VER/{lap}_tel.json") for _driver, lap in refs]

    class _Stream:
        def request(self, items: list[Any]) -> list[Future[Any]]:
            assert len(started) == 1  # before the laps are queued
            futures: list[Future[Any]] = []
            for (_driver, lap), _request in items:
                future: Future[Any] = Future()
                future.set_result({"tel": {"lap": lap}})
                futures.append(future)
            return futures

    remembered: list[tuple[str, int]] = []

    def pending(asked: list[tuple[str, int]], *, skip_cache: bool) -> tuple[Any, ...]:
        assert not skip_cache
        return requests[: len(asked)], refs[: len(asked)], []

    session = SimpleNamespace(
        enable_cache=True,
        _lazy_stream_writes=[],
        _fetch_telemetry_batch_from_refs=pending,
        _should_skip_telemetry_fetch=lambda _driver: False,
        _queue_lazy_lookahead=lambda _stream, _wave: None,
        _remember_telemetry_payload=lambda driver, lap, _tel: remembered.append((driver, lap)),
    )
    found = core.Session._stream_telemetry_payloads(
        session, _Stream(), refs, refs, ultra_cold=False
    )
    assert [(driver, lap) for driver, lap, _tel in found] == refs == remembered
    assert started == [(requests, [True, True, True], True, True)]
    # A lone lap is left to its own request.
    started.clear()

    class _LoneStream(_Stream):
        def request(self, items: list[Any]) -> list[Future[Any]]:
            assert started == []
            assert len(items) == 1
            future: Future[Any] = Future()
            future.set_result(None)
            return [future]

    lone = core.Session._stream_telemetry_payloads(
        session, _LoneStream(), refs[:1], refs[:1], ultra_cold=False
    )
    assert lone == []
    assert started == []
