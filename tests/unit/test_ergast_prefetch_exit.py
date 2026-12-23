"""The background classification fetch: exit, prefetched bodies and retries."""

from __future__ import annotations

import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from tif1 import first_wave, http_session, payload_loader
from tif1.ergast import payloads
from tif1.exceptions import NetworkError

SRC = Path(payloads.__file__).parents[2]
URL = "https://cdn.example/2025/chinese-grand-prix/results.json"
BODY = b'{"MRData": {"RaceTable": {"Races": []}}}'

_EXIT_SCRIPT = """
import threading, time
from tif1.ergast.payloads import ErgastPayloadLoader
from tif1.payload_loader import InMemoryTransport

both = threading.Barrier(3)

def slow(url):
    both.wait(10)
    time.sleep(30)

transport = InMemoryTransport({"a/results.json": slow, "b/results.json": slow})
loader = ErgastPayloadLoader(transport=transport, enable_cache=False)
refs = [(2024, "a", "results.json"), (2024, "b", "results.json")]
threading.Thread(target=loader.stats_payloads, args=(refs,), daemon=True).start()
both.wait(10)  # both files are being fetched when the script ends
print("done", flush=True)
"""


def test_a_running_background_fetch_does_not_delay_exit(tmp_path: Path) -> None:
    env = dict(os.environ, PYTHONPATH=str(SRC), HOME=str(tmp_path), USERPROFILE=str(tmp_path))
    env["TIF1_CACHE_DIR"] = str(tmp_path / "cache")
    result = subprocess.run(
        [sys.executable, "-c", _EXIT_SCRIPT],
        capture_output=True,
        text=True,
        env=env,
        timeout=20,  # the fetches take 30 s
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "done"


def test_map_in_daemon_threads_keeps_order_and_the_worker_limit() -> None:
    active: set[int] = set()
    peak = [0]
    lock = threading.Lock()

    def work(item: int) -> int:
        with lock:
            active.add(item)
            peak[0] = max(peak[0], len(active))
        time.sleep(0.01)
        with lock:
            active.discard(item)
        return item * 2

    assert payloads._map_in_daemon_threads(work, list(range(12)), 3) == [2 * i for i in range(12)]
    assert 1 < peak[0] <= 3


def test_map_in_daemon_threads_raises_the_first_error_in_order() -> None:
    def work(item: int) -> int:
        if item in (1, 3):
            raise ValueError(item)
        return item

    with pytest.raises(ValueError, match="1"):
        payloads._map_in_daemon_threads(work, [0, 1, 2, 3], 4)


def test_map_in_daemon_threads_without_new_threads(monkeypatch) -> None:
    def refuse(_self) -> None:
        raise RuntimeError("can't start new thread")

    monkeypatch.setattr(threading.Thread, "start", refuse)
    assert payloads._map_in_daemon_threads(str, [1, 2, 3], 4) == ["1", "2", "3"]


@pytest.fixture
def client(monkeypatch):
    """Stdlib requests are recorded and fail; the niquests-only request answers."""
    first_wave.reset()
    asked: list[str] = []

    class _Client:
        def get_with_status(self, url: str, timeout: float):
            assert timeout > 0
            asked.append("stdlib")
            raise ConnectionResetError(url)

        def close(self) -> None:
            pass

    def _niquests(self, url: str, *, timeout: float) -> dict:
        asked.append("niquests")
        raise NetworkError(url=url, status_code=None)

    monkeypatch.setattr(first_wave, "standalone_client", _Client)
    monkeypatch.setattr(http_session, "_shared_session", None)
    monkeypatch.setattr(payload_loader.NiquestsTransport, "get_json_niquests", _niquests)
    yield asked
    first_wave.reset()


def _slot(status: int, body: bytes | None, *, age: float = 0.0) -> None:
    slot = first_wave._Slot(time.monotonic() - age)
    slot.status, slot.body = status, body
    slot.done.set()
    first_wave._slots[URL] = slot


def test_stats_fetch_takes_the_prefetched_body(client) -> None:
    get_json = payloads._stdlib_get_json(payload_loader.NiquestsTransport())
    assert get_json is not None
    _slot(200, BODY)
    assert get_json(URL, timeout=5) == {"MRData": {"RaceTable": {"Races": []}}}
    assert client == []
    assert not first_wave.pending(URL)


def test_a_failed_stats_request_is_repeated_once(client) -> None:
    get_json = payloads._stdlib_get_json(payload_loader.NiquestsTransport())
    assert get_json is not None
    with pytest.raises(NetworkError):
        get_json(URL, timeout=5)
    assert client == ["stdlib", "niquests"]


def test_an_old_prefetched_body_is_dropped(client) -> None:
    _slot(200, BODY, age=first_wave.BODY_MAX_AGE - 5)
    assert first_wave.take(URL) == BODY
    _slot(200, BODY, age=first_wave.BODY_MAX_AGE + 5)
    assert first_wave.take(URL) is None
    assert not first_wave.pending(URL)
