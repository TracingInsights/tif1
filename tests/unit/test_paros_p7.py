"""The index of the new file formats (Paros P7): ``formats.v1.json`` and its readers.

Offline. The first wave runs over fake ``http.client`` connections, the bundle
over an ``InMemoryTransport`` and the per-file JSON over a stub of the niquests
path, which records every URL.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import threading
import time
from typing import Any

import meteorjson as orjson
import pytest

from tif1 import async_fetch, core, first_wave, published_formats, session_bundle
from tif1.cache import get_cache
from tif1.cdn import get_cdn_manager
from tif1.config import Config, get_config
from tif1.core_utils.session_bundle import BUNDLE_FILE, encode_bundle
from tif1.payload_loader import InMemoryTransport, get_url_loader
from tif1.published_formats import COLUMNAR_TELEMETRY, INDEX_FILE, SESSION_BUNDLE

YEAR, GP, SESSION = 2025, "Test%20Grand%20Prix", "Race"
NAME = "Test Grand Prix/Race"
PATHS = ("drivers.json", "session_laptimes.json")
FILES: dict[str, dict[str, Any]] = {
    "drivers.json": {"drivers": [{"driver": "VER", "dn": "1", "team": "Red Bull Racing"}]},
    "session_laptimes.json": {"VER": {"lap": [1, 2], "time": [95.1, 94.2]}},
    "weather.json": {"wT": [0.0], "wAT": [29.1]},
}
BOTH = (SESSION_BUNDLE, COLUMNAR_TELEMETRY)
#: As shipped: the fixture below empties it for the other tests.
_NAMED_SEASONS = dict(published_formats.COMPLETE_SEASONS)
INDEX_URL = f"https://cdn.jsdelivr.net/gh/TracingInsights/{YEAR}@main/{INDEX_FILE}"
_PREFETCH = first_wave.prefetch


def _source() -> Any:
    return get_cdn_manager().get_sources()[0]


def _url(path: str) -> str:
    return _source().format_url(YEAR, GP, SESSION, path)


def _bundle() -> bytes:
    return encode_bundle(
        {name: orjson.dumps(body) for name, body in FILES.items()}, built_at=time.time()
    )


def _index(**sessions: tuple[str, ...]) -> bytes:
    return published_formats.encode_index(sessions or {NAME: BOTH})


def _plan(session: str = SESSION) -> tuple[list[str], Any]:
    urls, hooks = published_formats.first_wave_urls(YEAR, GP, session, _source(), PATHS)
    return [url.rsplit("/", 1)[-1] for url in urls], hooks


def _answer(hooks: Any, status: int | None, body: bytes | None = None) -> None:
    (hook,) = hooks.values()
    hook(status, body)


def _next_process() -> None:
    """Forget what the process knows: the stored answer must do."""
    published_formats.reset()
    session_bundle.reset()


def _age(hours: float) -> None:
    """Make the answer of the year ``hours`` old, in the process and in the cache."""
    fetched_at, sessions = published_formats._years[YEAR]
    then = fetched_at - hours * 3600.0
    published_formats._years[YEAR] = (then, sessions)
    stored = None if sessions is None else {k: sorted(v) for k, v in sessions.items()}
    get_cache().set_entry("json", f"formats/{YEAR}", {"fetched_at": then, "sessions": stored})


@pytest.fixture(autouse=True)
def automatic(monkeypatch):
    """The defaults of a user: both options automatic (the suite's conftest turns them off)."""
    config = get_config()._config
    monkeypatch.setitem(config, "session_bundle", None)
    monkeypatch.setitem(config, "telemetry_columnar", None)
    monkeypatch.setitem(config, "offline_mode", False)
    monkeypatch.setitem(config, "cdn_hedge", False)
    # The tests' season is one whose index is asked for.
    monkeypatch.setattr(published_formats, "FIRST_INDEXED_SEASON", YEAR)
    monkeypatch.setattr(published_formats, "COMPLETE_SEASONS", {})
    prefetched: list[str] = []
    monkeypatch.setattr(first_wave, "prefetch", lambda urls, **_kwargs: prefetched.extend(urls))
    _next_process()
    yield prefetched
    _next_process()


# -- the file ----------------------------------------------------------------------


def test_the_defaults_are_automatic_and_the_env_takes_auto(monkeypatch):
    monkeypatch.delenv("TIF1_SESSION_BUNDLE", raising=False)
    monkeypatch.delenv("TIF1_TELEMETRY_COLUMNAR", raising=False)
    fresh = object.__new__(Config)  # not the singleton: the values of a new process
    Config.__init__(fresh)
    assert fresh._config["session_bundle"] is None
    assert fresh._config["telemetry_columnar"] is None
    config = get_config()
    snapshot = dict(config._config)
    try:
        for value, expected in (("true", True), ("0", False), ("auto", None), ("AUTO", None)):
            monkeypatch.setenv("TIF1_SESSION_BUNDLE", value)
            monkeypatch.setenv("TIF1_TELEMETRY_COLUMNAR", value)
            Config._load_env(config)
            assert config.get("session_bundle") is expected
            assert published_formats.switch(config, "telemetry_columnar") is expected
    finally:
        config._config.clear()
        config._config.update(snapshot)
    # A .tif1rc or config.set may hold the strings.
    for value, expected in (("auto", None), ("false", False), ("off", False), ("1", True)):
        monkeypatch.setitem(config._config, "session_bundle", value)
        assert published_formats.switch(config, "session_bundle") is expected


def test_an_index_round_trips_and_keeps_names_it_does_not_know():
    body = published_formats.encode_index(
        {"B GP/Race": ["tel.v3", "tel.v3", "tel.v9"], "A GP/Sprint": [SESSION_BUNDLE]},
        built_at=5.0,
    )
    assert orjson.loads(body) == {
        "format": 1,
        "built_at": 5.0,
        "sessions": {"A GP/Sprint": ["session.v1"], "B GP/Race": ["tel.v3", "tel.v9"]},
    }
    assert published_formats.decode_index(body) == {
        "A GP/Sprint": frozenset({"session.v1"}),
        "B GP/Race": frozenset({"tel.v3", "tel.v9"}),
    }


@pytest.mark.parametrize(
    "body",
    [b"", b"[]", b"{}", b'{"format": 2, "sessions": {}}', b'{"format": 1, "sessions": []}'],
)
def test_another_file_is_not_an_index(body):
    with pytest.raises(ValueError, match=r"not a formats\.v1 index"):
        published_formats.decode_index(body)


def test_odd_entries_of_an_index_are_left_out():
    body = b'{"format": 1, "sessions": {"A/Race": "tel.v3", "B/Race": ["tel.v3", 3]}}'
    assert published_formats.decode_index(body) == {"B/Race": frozenset({"tel.v3"})}


# -- the first requests ------------------------------------------------------------


def test_a_season_nobody_asked_about_gets_the_index_beside_todays_files():
    names, hooks = _plan()
    assert names == [*PATHS, INDEX_FILE]
    assert list(hooks) == [INDEX_URL]
    assert not published_formats.announced(YEAR, GP, SESSION, SESSION_BUNDLE)


def test_a_season_without_an_index_is_asked_once_a_day(automatic):
    _answer(_plan()[1], 404)
    assert automatic == []
    for _process in range(2):
        assert _plan() == ([*PATHS], None)  # no request, in this process and in the next
        assert _plan("Qualifying") == ([*PATHS], None)
        assert not published_formats.announced(YEAR, GP, SESSION, SESSION_BUNDLE)
        assert not published_formats.announced(YEAR, GP, SESSION, COLUMNAR_TELEMETRY)
        _next_process()
    _plan()
    _age(published_formats.MISSING_TTL_HOURS + 0.1)
    assert _plan()[0] == [*PATHS, INDEX_FILE]
    _next_process()
    assert _plan()[0] == [*PATHS, INDEX_FILE]


def test_the_stored_answer_is_not_session_data():
    _answer(_plan()[1], 200, _index())
    cache = get_cache()
    assert cache.has_json_entry(f"formats/{YEAR}")
    assert not cache.has_session_data(YEAR, GP, SESSION)


def test_an_announced_session_starts_its_bundle_and_is_final(automatic):
    _answer(_plan()[1], 200, _index())
    assert automatic == [_url(BUNDLE_FILE)]  # started on the wave's thread
    for _process in range(2):
        assert published_formats.announced(YEAR, GP, SESSION, SESSION_BUNDLE)
        assert published_formats.announced(YEAR, GP, SESSION, COLUMNAR_TELEMETRY)
        assert published_formats.announced(YEAR, "Test Grand Prix", SESSION, SESSION_BUNDLE)
        assert not published_formats.announced(YEAR, GP, "Qualifying", SESSION_BUNDLE)
        assert not published_formats.announced(YEAR + 1, GP, SESSION, SESSION_BUNDLE)
        assert _plan() == ([BUNDLE_FILE], None)  # the bundle alone, the index never again
        _age(1000.0)
        assert _plan() == ([BUNDLE_FILE], None)
        _next_process()


def test_a_session_half_published_asks_again_after_the_ttl(automatic):
    _answer(_plan()[1], 200, _index(**{NAME: (SESSION_BUNDLE,)}))
    assert published_formats.announced(YEAR, GP, SESSION, SESSION_BUNDLE)
    assert not published_formats.announced(YEAR, GP, SESSION, COLUMNAR_TELEMETRY)
    assert _plan() == ([BUNDLE_FILE], None)
    _age(published_formats.TTL_HOURS + 0.1)
    names, hooks = _plan()
    assert names == [BUNDLE_FILE, INDEX_FILE]
    del automatic[:]
    _answer(hooks, 200, _index())
    assert automatic == []  # the bundle is in the wave already
    assert published_formats.announced(YEAR, GP, SESSION, COLUMNAR_TELEMETRY)
    assert _plan() == ([BUNDLE_FILE], None)


def test_files_that_appear_later_are_found_after_the_ttl(automatic):
    _answer(_plan()[1], 200, _index(**{"Other Grand Prix/Race": BOTH}))
    assert automatic == []
    assert _plan() == ([*PATHS], None)
    _next_process()
    assert _plan() == ([*PATHS], None)
    assert not published_formats.announced(YEAR, GP, SESSION, COLUMNAR_TELEMETRY)
    _age(published_formats.TTL_HOURS + 0.1)
    names, hooks = _plan()
    assert names == [*PATHS, INDEX_FILE]
    _answer(hooks, 200, _index())
    assert automatic == [_url(BUNDLE_FILE)]
    assert published_formats.announced(YEAR, GP, SESSION, COLUMNAR_TELEMETRY)


@pytest.mark.parametrize("answer", [(None, None), (500, None), (200, b"not json"), (200, b"{}")])
def test_no_answer_is_no_verdict(automatic, answer):
    _answer(_plan()[1], *answer)
    assert automatic == []
    assert not published_formats.announced(YEAR, GP, SESSION, SESSION_BUNDLE)
    assert not get_cache().has_json_entry(f"formats/{YEAR}")
    assert _plan()[0] == [*PATHS, INDEX_FILE]  # the next cold session asks again


def test_the_options_set_by_hand_never_ask_for_the_index(monkeypatch):
    config = get_config()._config
    monkeypatch.setitem(config, "session_bundle", True)
    assert _plan()[0] == [BUNDLE_FILE, INDEX_FILE]  # tel.v3 is still automatic
    monkeypatch.setitem(config, "telemetry_columnar", True)
    assert _plan() == ([BUNDLE_FILE], None)
    monkeypatch.setitem(config, "session_bundle", False)
    monkeypatch.setitem(config, "telemetry_columnar", True)
    assert _plan() == ([*PATHS], None)
    monkeypatch.setitem(config, "telemetry_columnar", False)
    assert _plan() == ([*PATHS], None)
    monkeypatch.setitem(config, "telemetry_columnar", None)
    assert _plan()[0] == [*PATHS, INDEX_FILE]  # one automatic option is enough
    monkeypatch.setitem(config, "cdn_first_wave", False)
    assert _plan() == ([*PATHS], None)


def test_one_option_off_does_not_start_the_bundle(automatic, monkeypatch):
    monkeypatch.setitem(get_config()._config, "session_bundle", False)
    _answer(_plan()[1], 200, _index())
    assert automatic == []
    assert published_formats.announced(YEAR, GP, SESSION, COLUMNAR_TELEMETRY)
    assert _plan() == ([*PATHS], None)


def test_the_cold_get_session_asks_for_the_index(monkeypatch):
    monkeypatch.setitem(get_config()._config, "cdn_preconnect", True)
    monkeypatch.setattr(core, "_preconnect_started", False)
    monkeypatch.setattr(core, "THREADS_AVAILABLE", True)
    calls: list[tuple[list[str], list[str]]] = []

    def _record(urls: list[str], *, timeout: float, hooks: Any = None) -> None:
        calls.append(([url.rsplit("/", 1)[-1] for url in urls], list(hooks or ())))

    monkeypatch.setattr(first_wave, "start", _record)
    core.get_session(2025, "Bahrain Grand Prix", "Race", lib="pandas")
    assert calls == [([*PATHS, INDEX_FILE], [INDEX_URL])]


# -- the first wave ----------------------------------------------------------------


class _Response:
    will_close = False

    def __init__(self, status: int, body: bytes) -> None:
        self.status = status
        self._body = body

    def read(self) -> bytes:
        return self._body

    def getheader(self, _name: str) -> str | None:
        return None


class _Connection:
    sock = None

    def __init__(self, server: _Server) -> None:
        self.server = server
        self.target = ""

    def request(self, _method: str, target: str, **_kwargs: Any) -> None:
        self.target = target
        with self.server.lock:
            self.server.requests.append(target.rsplit("/", 1)[-1])

    def getresponse(self) -> _Response:
        route = self.server.routes.get(self.target.rsplit("/", 1)[-1], (404, b""))
        if isinstance(route, BaseException):
            raise route
        return _Response(*route)

    def close(self) -> None:
        pass


class _Server:
    def __init__(self) -> None:
        self.routes: dict[str, Any] = {}
        self.requests: list[str] = []
        self.lock = threading.Lock()
        self.connections_made = 0

    def factory(self, _host: str, _port: int, **_kwargs: Any) -> _Connection:
        with self.lock:
            self.connections_made += 1
        return _Connection(self)


@pytest.fixture
def server(monkeypatch):
    monkeypatch.setattr(first_wave, "prefetch", _PREFETCH)  # the real one
    first_wave.reset()
    fake = _Server()
    monkeypatch.setattr(first_wave, "_connection_factory", fake.factory)
    monkeypatch.setattr(first_wave, "_tls_context", lambda: "tls-context")
    yield fake
    first_wave.reset()


def _wait(done: Any) -> None:
    deadline = time.monotonic() + 5
    while not done() and time.monotonic() < deadline:
        time.sleep(0.005)
    assert done()


def _wave() -> list[str]:
    urls, hooks = published_formats.first_wave_urls(YEAR, GP, SESSION, _source(), PATHS)
    first_wave.start(urls, timeout=5, hooks=hooks)
    return urls


def test_the_wave_takes_a_missing_index_without_a_slot_or_a_warm_up(server):
    server.routes["drivers.json"] = (200, orjson.dumps(FILES["drivers.json"]))
    urls = _wave()
    _wait(lambda: YEAR in published_formats._years and published_formats._years[YEAR][0] > 0)
    assert published_formats._years[YEAR][1] is None
    assert first_wave._warm_urls == urls[:2]  # niquests is warmed for the files only
    assert not first_wave.pending(urls[2])
    assert not first_wave._hooks
    assert orjson.loads(first_wave.take(urls[0]) or b"") == FILES["drivers.json"]
    assert sorted(server.requests) == sorted([*PATHS, INDEX_FILE])
    assert not published_formats.announced(YEAR, GP, SESSION, SESSION_BUNDLE)


def test_the_wave_fetches_an_announced_bundle_and_the_reader_takes_it(server, monkeypatch):
    for name in PATHS:
        server.routes[name] = (200, orjson.dumps(FILES[name]))
    server.routes[INDEX_FILE] = (200, _index())
    server.routes[BUNDLE_FILE] = (200, _bundle())
    urls = _wave()
    _wait(lambda: published_formats.announced(YEAR, GP, SESSION, SESSION_BUNDLE))
    assert first_wave.pending(_url(BUNDLE_FILE))
    transport = InMemoryTransport({})
    monkeypatch.setattr(get_url_loader(), "transport", transport)
    # The two files of the wave are taken as they are: the bundle is not asked.
    assert session_bundle.member(YEAR, GP, SESSION, "drivers.json") is None
    assert first_wave.pending(urls[0])
    # A member outside the wave comes from the bundle that the wave fetched.
    body = session_bundle.member(YEAR, GP, SESSION, "weather.json", write_cache=False)
    assert orjson.loads(body) == FILES["weather.json"]
    assert transport.calls == []
    assert sorted(server.requests) == sorted([*PATHS, INDEX_FILE, BUNDLE_FILE])


def test_a_failing_hook_or_request_stays_inside_the_wave(server):
    server.routes[INDEX_FILE] = OSError("reset")
    _wave()
    _wait(lambda: not first_wave._hooks)
    assert published_formats._years.get(YEAR, (0.0, None)) == (0.0, None)

    def _boom(_status: int | None, _body: bytes | None) -> None:
        raise RuntimeError("hook")

    first_wave.start([_url("x.json")], timeout=5, hooks={_url("x.json"): _boom})
    _wait(lambda: not first_wave._hooks)
    assert first_wave.take_status(_url("x.json")) == (404, None)


# -- the readers -------------------------------------------------------------------


class _Niquests:
    """The per-file JSON over a fake niquests path, the bundle over an InMemoryTransport."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, bundle: bytes | None) -> None:
        self.json_urls: list[str] = []
        files = {} if bundle is None else {f"{GP}/{SESSION}/{BUNDLE_FILE}": bundle}
        self.transport = InMemoryTransport(files)
        monkeypatch.setattr(get_url_loader(), "transport", self.transport)
        monkeypatch.setattr(async_fetch, "_get_async_session", lambda: object())

        class _Reply:
            def __init__(self, name: str) -> None:
                self.headers: dict[str, str] = {}
                self.status_code = 200 if name in FILES else 404
                self.content = orjson.dumps(FILES.get(name, {}))

            def raise_for_status(self) -> None:
                if self.status_code >= 400:
                    raise RuntimeError(self.status_code)

        def get_resolved(_client: Any, url: str, _timeout: Any) -> Any:
            self.json_urls.append(url)
            return _Reply(url.rsplit("/", 1)[1])

        monkeypatch.setattr(async_fetch, "_get_resolved", get_resolved)

    def fetch(self, *paths: str) -> list[Any]:
        requests = [(YEAR, GP, SESSION, path) for path in paths]
        return asyncio.run(
            async_fetch.fetch_multiple_async(requests, use_cache=False, write_cache=False)
        )


def _announce(*names: str) -> None:
    published_formats._years[YEAR] = (time.time(), {NAME: frozenset(names)})


def test_on_todays_cdn_no_reader_asks_for_a_new_file(monkeypatch):
    stub = _Niquests(monkeypatch, _bundle())
    assert session_bundle.enabled()
    assert stub.fetch("drivers.json", "weather.json") == [
        FILES["drivers.json"],
        FILES["weather.json"],
    ]
    assert stub.transport.calls == []  # no bundle request, so none that fails
    assert len(stub.json_urls) == 2
    assert session_bundle.start(YEAR, GP, SESSION) is None


def test_an_announced_bundle_serves_its_members(monkeypatch):
    stub = _Niquests(monkeypatch, _bundle())
    _announce(SESSION_BUNDLE)
    assert stub.fetch("drivers.json", "weather.json") == [
        FILES["drivers.json"],
        FILES["weather.json"],
    ]
    assert len(stub.transport.calls) == 1
    assert stub.json_urls == []


def test_an_announced_bundle_that_is_missing_falls_back_to_the_files(monkeypatch):
    stub = _Niquests(monkeypatch, None)
    _announce(SESSION_BUNDLE)
    assert stub.fetch("drivers.json") == [FILES["drivers.json"]]
    assert len(stub.transport.calls) == 1
    assert len(stub.json_urls) == 1
    assert get_cache().is_known_missing(f"{YEAR}/{GP}/{SESSION}/{BUNDLE_FILE}")


def test_the_columnar_files_are_asked_for_where_they_are_announced(monkeypatch):
    monkeypatch.setattr(async_fetch.json_utils, "native_columnar_decoder_available", lambda: True)
    config = get_config()
    monkeypatch.setitem(config._config, "validate_telemetry", True)
    where = (YEAR, GP, SESSION)
    started: list[tuple[Any, ...]] = []
    monkeypatch.setattr(
        async_fetch, "_driver_file_future", lambda *args, **_kwargs: started.append(args)
    )
    requests = [(YEAR, GP, SESSION, f"VER/{lap}_tel.json") for lap in (1, 2, 11)]
    flags = [True, True, True]

    assert not async_fetch._columnar_enabled(config, False, where)
    assert not async_fetch._columnar_enabled(config, False)
    async_fetch._start_wave_driver_files(requests, flags, False, False)
    async_fetch._start_wave_driver_files([], [], False, False)
    assert started == []

    _announce(SESSION_BUNDLE)
    assert not async_fetch._columnar_enabled(config, False, where)
    _announce(COLUMNAR_TELEMETRY)
    assert async_fetch._columnar_enabled(config, False, where)
    assert not async_fetch._columnar_enabled(config, False, (YEAR, GP, "Qualifying"))
    assert not async_fetch._columnar_enabled(config, True, where)  # validated telemetry
    async_fetch._start_wave_driver_files(requests, flags, False, False)
    assert [args[3:] for args in started] == [("VER", 1), ("VER", 11)]

    monkeypatch.setitem(config._config, "telemetry_columnar", True)
    assert async_fetch._columnar_enabled(config, False)
    monkeypatch.setitem(config._config, "telemetry_columnar", False)
    assert not async_fetch._columnar_enabled(config, False, where)


# -- processes ---------------------------------------------------------------------


def test_the_module_imports_no_frame_library():
    code = (
        "import sys, tif1.published_formats\n"
        "loaded = [m for m in ('pandas', 'numpy', 'polars', 'niquests') if m in sys.modules]\n"
        "assert not loaded, loaded\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork")
def test_a_forked_child_gets_its_own_lock():
    code = (
        "import os, sys\n"
        "from tif1 import published_formats\n"
        "published_formats._lock.acquire()\n"
        "if os.fork() == 0:\n"
        "    os._exit(0 if published_formats._lock.acquire(timeout=2) else 3)\n"
        "sys.exit(os.waitpid(-1, 0)[1] >> 8)\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


# -- the data pipeline's side ------------------------------------------------------


def test_the_index_builder_lists_what_a_checkout_holds_completely(tmp_path, monkeypatch):
    import importlib.util
    from pathlib import Path

    tool = Path(__file__).resolve().parents[2] / "tools" / "data" / "build_formats_index.py"
    spec = importlib.util.spec_from_file_location("build_formats_index", tool)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    def session(name: str, *files: str) -> None:
        for file in ("drivers.json", *files):
            path = tmp_path / "Test Grand Prix" / name / file
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"{}")

    laps = [f"VER/{lap}_tel.json" for lap in (1, 2, 11)]
    session("Race", BUNDLE_FILE, *laps, "VER/tel.v3.1.bin", "VER/tel.v3.11.bin")
    session("Qualifying", BUNDLE_FILE, *laps, "VER/tel.v3.1.bin")  # laps 11-20 lack their file
    session("Sprint", *laps, "VER/tel.v3.1.bin", "VER/tel.v3.11.bin", "HAM/7_tel.json")
    session("Sprint Qualifying", "VER/1_tel.json", "VER/11_tel.json.gz", "VER/tel.v3.1.bin")
    session("Practice 3", "VER/1_tel.json.gz", "VER/tel.v3.1.bin")
    session("Practice 1", "VER/tel.v3.1.bin")  # no lap file: nothing to announce
    session("Practice 2", *laps, "VER/tel.v3.1.bin", "VER/tel.v3.11.bin")
    assert module.build(tmp_path) == {
        "Test Grand Prix/Practice 2": [COLUMNAR_TELEMETRY],
        "Test Grand Prix/Practice 3": [COLUMNAR_TELEMETRY],
        "Test Grand Prix/Qualifying": [SESSION_BUNDLE],
        "Test Grand Prix/Race": [SESSION_BUNDLE, COLUMNAR_TELEMETRY],
    }
    on_disk = module.build(tmp_path)
    for command in (["init", "-q"], ["add", "--force", "."]):
        subprocess.run(["git", "-C", str(tmp_path), *command], check=True)
    assert module.build(tmp_path, git=True) == on_disk
    monkeypatch.setattr(sys, "argv", ["tool", "--repo-dir", str(tmp_path)])
    assert module.main() == 0
    written = published_formats.decode_index((tmp_path / INDEX_FILE).read_bytes())
    assert written[NAME] == frozenset(BOTH)
    monkeypatch.setattr(sys, "argv", ["tool", "--repo-dir", str(tmp_path), "--check"])
    assert module.main() == 0
    (tmp_path / "Test Grand Prix" / "Race" / BUNDLE_FILE).unlink()
    assert module.main() == 1


def test_an_announcement_drops_the_verdicts_of_an_earlier_404():
    cache = get_cache()
    bundle_key = f"{YEAR}/{GP}/{SESSION}/{BUNDLE_FILE}"
    tel_key = f"{YEAR}/{GP}/{SESSION}/{async_fetch.COLUMNAR_SESSION_MARKER}"
    other = f"{YEAR}/{GP}/Qualifying/{BUNDLE_FILE}"
    for key in (bundle_key, tel_key, other):
        cache.record_missing(key)
    _answer(_plan()[1], 200, _index())
    assert not cache.is_known_missing(bundle_key)
    assert not cache.is_known_missing(tel_key)
    assert cache.is_known_missing(other)


def test_an_announcement_drops_the_verdicts_of_every_session_and_file_it_lists():
    cache = get_cache()
    file_key = f"{YEAR}/{GP}/{SESSION}/VER/tel.v3.11.bin"
    sprint = f"{YEAR}/{GP}/Sprint/{BUNDLE_FILE}"
    kept = [
        f"{YEAR}/{GP}/Sprint/VER/tel.v3.1.bin",  # the sprint is announced with a bundle only
        f"{YEAR}/{GP}/{SESSION}/weather.json",
        f"{YEAR - 1}/{GP}/{SESSION}/{BUNDLE_FILE}",
    ]
    for key in (file_key, sprint, *kept):
        cache.record_missing(key)
    sprint_name = NAME.rsplit("/", 1)[0] + "/Sprint"
    body = published_formats.encode_index({NAME: BOTH, sprint_name: [SESSION_BUNDLE]})
    _answer(_plan()[1], 200, body)
    assert not cache.is_known_missing(file_key)
    assert not cache.is_known_missing(sprint)
    assert all(cache.is_known_missing(key) for key in kept)


def test_a_later_season_of_the_process_asks_for_its_index_once(automatic, monkeypatch):
    monkeypatch.setitem(get_config()._config, "cdn_preconnect", True)
    monkeypatch.setattr(core, "_preconnect_started", True)  # the wave was of another season
    monkeypatch.setattr(core, "THREADS_AVAILABLE", True)
    monkeypatch.setattr(first_wave, "start", lambda *_args, **_kwargs: pytest.fail("a wave"))
    core.get_session(YEAR, "Bahrain Grand Prix", "Race", lib="pandas")
    assert automatic == [INDEX_URL]
    core.get_session(YEAR, "Bahrain Grand Prix", "Qualifying", lib="pandas")
    assert automatic == [INDEX_URL]


def test_a_prefetch_gives_the_answer_to_its_hook(server, monkeypatch):
    monkeypatch.setattr(first_wave, "prefetch", _PREFETCH)
    server.routes["drivers.json"] = (200, b"{}")
    _wave()
    answers: list[Any] = []
    server.routes["later.json"] = (404, b"")
    url = INDEX_URL.replace(INDEX_FILE, "later.json")
    first_wave.prefetch(
        [url], timeout=5, hooks={url: lambda status, body: answers.append((status, body))}
    )
    _wait(lambda: answers)
    assert answers == [(404, None)]


# -- the season lookahead ----------------------------------------------------------


@pytest.mark.parametrize(
    ("mode", "announced", "expected"),
    [
        (None, False, ["drivers.json", "session_laptimes.json"]),
        (None, True, [BUNDLE_FILE]),
        (True, False, [BUNDLE_FILE]),
        (False, True, ["drivers.json", "session_laptimes.json"]),
    ],
)
def test_the_lookahead_fetches_the_next_rounds_bundle_where_it_is_used(
    monkeypatch, mode, announced, expected
):
    from tif1 import session_lookahead

    config = get_config()._config
    monkeypatch.setitem(config, "session_bundle", mode)
    for key, value in (("cdn_preconnect", True), ("session_lookahead", True), ("ci_mode", False)):
        monkeypatch.setitem(config, key, value)
    calls: list[list[str]] = []
    monkeypatch.setattr(first_wave, "prefetch", lambda urls, **_kwargs: calls.append(urls) or urls)
    monkeypatch.setattr(first_wave, "discard", lambda _urls: None)
    if announced:
        published_formats._years[YEAR] = (time.time(), {"Japanese Grand Prix/Race": BOTH})
    session_lookahead.reset()
    try:
        session_lookahead.on_get_session(YEAR, "Australian Grand Prix", "Race", None, True)
        for path in ("drivers.json", "session_laptimes.json"):
            session_lookahead.note_fetch(YEAR, "Australian%20Grand%20Prix", "Race", path)
        session_lookahead.on_get_session(YEAR, "Chinese Grand Prix", "Race", None, True)
    finally:
        session_lookahead.reset()
    assert [[url.rsplit("/", 1)[-1] for url in urls] for urls in calls] == [expected]
    assert all("Japanese%20Grand%20Prix/Race/" in url for url in calls[0])


def test_a_season_loop_keeps_fetching_bundles_ahead(monkeypatch):
    from tif1 import session_lookahead

    config = get_config()._config
    for key, value in (("cdn_preconnect", True), ("session_lookahead", True), ("ci_mode", False)):
        monkeypatch.setitem(config, key, value)
    calls: list[list[str]] = []
    discarded: list[str] = []
    monkeypatch.setattr(first_wave, "prefetch", lambda urls, **_kwargs: calls.append(urls) or urls)
    monkeypatch.setattr(first_wave, "discard", discarded.extend)
    published_formats._years[YEAR] = (
        time.time(),
        {f"{gp} Grand Prix/Race": BOTH for gp in ("Japanese", "Bahrain", "Saudi Arabian")},
    )
    session_lookahead.reset()
    try:
        session_lookahead.on_get_session(YEAR, "Australian Grand Prix", "Race", None, True)
        for path in ("drivers.json", "session_laptimes.json"):
            session_lookahead.note_fetch(YEAR, "Australian%20Grand%20Prix", "Race", path)
        session_lookahead.on_get_session(YEAR, "Chinese Grand Prix", "Race", None, True)
        session_lookahead.note_fetch(YEAR, "Chinese%20Grand%20Prix", "Race", "drivers.json")
        session_lookahead.on_get_session(YEAR, "Japanese Grand Prix", "Race", None, True)
        japan = calls[0][0]
        assert japan.endswith("/Japanese%20Grand%20Prix/Race/" + BUNDLE_FILE)
        assert japan not in discarded  # the third round keeps the bundle fetched for it
        # The third round is served by its bundle: the loop goes on with bundles.
        session_lookahead.note_fetch(YEAR, "Japanese%20Grand%20Prix", "Race", BUNDLE_FILE)
        session_lookahead.on_get_session(YEAR, "Bahrain Grand Prix", "Race", None, True)
    finally:
        session_lookahead.reset()
    names = [[url.rsplit("/", 1)[-1] for url in urls] for urls in calls]
    assert names == [[BUNDLE_FILE], [BUNDLE_FILE], [BUNDLE_FILE]]
    assert "Saudi%20Arabian%20Grand%20Prix/Race/" in calls[-1][0]


def test_a_downloaded_bundle_is_noted_for_the_season_loop(monkeypatch):
    from tif1 import session_lookahead

    noted: list[tuple[Any, ...]] = []
    monkeypatch.setattr(session_lookahead, "note_fetch", lambda *args: noted.append(args))
    _Niquests(monkeypatch, _bundle())
    _announce(SESSION_BUNDLE)
    session_bundle.member(YEAR, GP, SESSION, "weather.json", write_cache=False)
    assert noted == [(YEAR, GP, SESSION, BUNDLE_FILE)]


# -- seasons that do not change any more ---------------------------------------------


def test_the_finished_seasons_are_named_with_both_formats():
    assert set(_NAMED_SEASONS) == set(range(2018, 2027))
    assert all(formats == set(BOTH) for formats in _NAMED_SEASONS.values())


def test_an_earlier_season_is_never_asked_about(automatic, monkeypatch):
    monkeypatch.setattr(published_formats, "FIRST_INDEXED_SEASON", YEAR + 1)
    monkeypatch.setattr(published_formats, "_known", _no_lookup)
    assert _plan() == ([*PATHS], None)
    assert not published_formats.announced(YEAR, GP, SESSION, SESSION_BUNDLE)


def test_a_complete_season_uses_its_files_without_an_index(automatic, monkeypatch):
    monkeypatch.setattr(published_formats, "FIRST_INDEXED_SEASON", YEAR + 1)
    monkeypatch.setattr(published_formats, "_known", _no_lookup)
    monkeypatch.setitem(published_formats.COMPLETE_SEASONS, YEAR, frozenset(BOTH))
    assert _plan() == ([BUNDLE_FILE], None)
    for name in BOTH:
        assert published_formats.announced(YEAR, GP, SESSION, name)


def test_a_season_complete_in_one_format_uses_that_one(automatic, monkeypatch):
    monkeypatch.setattr(published_formats, "FIRST_INDEXED_SEASON", YEAR + 1)
    monkeypatch.setitem(published_formats.COMPLETE_SEASONS, YEAR, frozenset({COLUMNAR_TELEMETRY}))
    assert _plan() == ([*PATHS], None)
    assert published_formats.announced(YEAR, GP, SESSION, COLUMNAR_TELEMETRY)
    assert not published_formats.announced(YEAR, GP, SESSION, SESSION_BUNDLE)


def test_an_indexed_season_adds_the_index_to_what_is_complete(automatic, monkeypatch):
    monkeypatch.setitem(published_formats.COMPLETE_SEASONS, YEAR, frozenset({SESSION_BUNDLE}))
    urls, hooks = _plan()
    assert urls == [BUNDLE_FILE, INDEX_FILE]
    _answer(hooks, 200, _index())
    assert published_formats.announced(YEAR, GP, SESSION, COLUMNAR_TELEMETRY)
    assert _plan() == ([BUNDLE_FILE], None)


def _no_lookup(_year: int) -> Any:
    raise AssertionError("no stored or fetched index for this season")
