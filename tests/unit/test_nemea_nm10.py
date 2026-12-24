"""The lone-lap lookahead of a cold loop over the drivers (Nemea NM10).

A loop that reads the fastest lap of every driver fetched one file per driver,
one after another. Once two lone laps follow each other in laps-row order the
same lap of the next drivers is fetched beside them, into ``first_wave`` slots.
Every request is served from memory by a fake stdlib client.
"""

from __future__ import annotations

import gc
import threading
from collections import Counter
from typing import Any

import meteorjson as orjson
import pandas as pd
import pytest

from tif1 import async_fetch, cdn, core, first_wave, http_session, payload_loader
from tif1.config import get_config
from tif1.exceptions import DataNotFoundError

from . import test_polars_session_wiring as wiring

CODES = [f"D{number:02d}" for number in range(12)]
#: The fixture's personal best (its ``pb`` flag) is lap 3; lap 2 is the quickest lap.
BEST = 3


class _Client:
    """The wave's stdlib client, answering from ``payloads`` and recording every file."""

    def __init__(self, payloads: dict[str, Any]) -> None:
        self.payloads = payloads
        self.lock = threading.Lock()
        self.requested: list[tuple[str, str]] = []

    def get_with_status(self, url: str, timeout: float) -> tuple[int, bytes | None]:  # noqa: ARG002
        path = url.split("/Race/", 1)[1]
        with self.lock:
            self.requested.append((path, threading.current_thread().name))
        if path not in self.payloads:
            return 404, None
        return 200, orjson.dumps(self.payloads[path])

    def get(self, url: str, timeout: float) -> bytes | None:
        return self.get_with_status(url, timeout)[1]

    def close(self) -> None:
        """Nothing is open."""

    def laps(self) -> Counter[str]:
        return Counter(path for path, _thread in self.requested if path.endswith("_tel.json"))

    def ahead(self) -> list[str]:
        return sorted(path for path, thread in self.requested if thread == "tif1-lookahead")


@pytest.fixture
def client(monkeypatch) -> Any:
    served: dict[str, Any] = {"drivers.json": {"drivers": []}}
    for number, code in enumerate(CODES):
        monkeypatch.setitem(wiring.LAP_STARTS, code, [300.0 + number, 395.0, 490.0])
        served["drivers.json"]["drivers"].append(
            {"driver": code, "dn": str(number + 1), "team": "T", "fn": "F", "ln": code}
        )
        served[f"{code}/laptimes.json"] = wiring._laptimes(code, str(number + 1), "T")
        for lap in (1, 2, 3):
            served[f"{code}/{lap}_tel.json"] = wiring._telemetry("1")
    fake = _Client(served)
    first_wave.reset()
    monkeypatch.setattr(first_wave, "_client", fake)
    monkeypatch.setattr(http_session, "_shared_session", None)

    def refused(_self: Any, url: str, **_kwargs: Any) -> Any:
        raise DataNotFoundError(url=url)

    monkeypatch.setattr(payload_loader.NiquestsTransport, "get_json_niquests", refused)
    fetch_multiple = async_fetch.fetch_multiple_async

    async def fetch(requests: list[tuple[int, str, str, str]], **options: Any) -> Any:
        """Telemetry through the real pipeline, the laps tables from memory."""
        if all(request[3].endswith("_tel.json") for request in requests):
            return await fetch_multiple(requests, **options)
        return [served.get(request[3]) for request in requests]

    monkeypatch.setattr(core, "fetch_multiple_async", fetch)
    monkeypatch.setattr(async_fetch, "fetch_multiple_async", fetch)
    monkeypatch.setitem(get_config()._config, "prefetch_all_telemetry_after_laps_load", False)
    monkeypatch.setitem(get_config()._config, "lazy_telemetry_lookahead", 1)
    yield fake
    _join_lookahead()  # a late thread would ask the next test's client
    first_wave.reset()


def _session(lib: str) -> core.Session:
    if lib == "polars":
        pytest.importorskip("polars")
    session = core.Session(2025, "Bahrain Grand Prix", "Race", enable_cache=False, lib=lib)
    session.load(telemetry="lazy", weather=False, messages=False)
    assert session._lazy_telemetry_order == CODES
    return session


def _fastest(session: core.Session, code: str) -> Any:
    return session.laps.pick_drivers(code).pick_fastest().get_car_data()


def _join_lookahead() -> None:
    for thread in threading.enumerate():
        if thread.name == "tif1-lookahead":
            thread.join(5)


def _settle() -> None:
    """Wait for the lookahead's bodies (its threads are daemons)."""
    _join_lookahead()
    for slot in list(first_wave._slots.values()):
        assert slot.done.wait(5)


def _files(codes: list[str], lap: int = BEST) -> list[str]:
    return [f"{code}/{lap}_tel.json" for code in codes]


@pytest.mark.parametrize("lib", ["pandas", "polars"])
class TestLoneLapLookahead:
    def test_a_loop_over_the_drivers_fetches_each_file_once(self, client, lib):
        session = _session(lib)
        frames = [_fastest(session, code) for code in CODES]
        _settle()
        assert client.laps() == Counter(_files(CODES))
        assert client.ahead() == _files(CODES[1:])  # from the second lap on
        assert not first_wave._slots

        eager = _session(lib)
        eager.load(telemetry="eager", weather=False, messages=False)
        for code, frame in zip(CODES, frames, strict=True):
            expected = _fastest(eager, code)
            assert type(frame) is type(expected)
            if lib == "polars":
                assert frame.schema == expected.schema
                assert frame.equals(expected)
            else:
                pd.testing.assert_frame_equal(pd.DataFrame(frame), pd.DataFrame(expected))

    def test_the_window_starts_at_the_second_driver_and_doubles(self, client, lib, monkeypatch):
        monkeypatch.setattr(core, "_LONE_LOOKAHEAD_DRIVERS", 5)
        session = _session(lib)
        # Drivers fetched ahead once the loop has read driver ``index``.
        for index, last in enumerate((0, 3, 6, 8, 9)):
            _fastest(session, CODES[index])
            _settle()
            assert client.ahead() == (_files(CODES[1 : last + 1]) if last else [])

    def test_drivers_out_of_order_fetch_nothing_ahead(self, client, lib):
        session = _session(lib)
        for code in (CODES[3], CODES[0], CODES[5], CODES[4]):
            _fastest(session, code)
        _settle()
        assert client.ahead() == []

    def test_unrelated_laps_fetch_nothing_ahead(self, client, lib):
        session = _session(lib)
        _ = session.get_driver(CODES[0]).get_lap(1).telemetry
        _ = session.get_driver(CODES[1]).get_lap(2).telemetry
        _settle()
        assert client.ahead() == []

    def test_the_same_lap_of_every_driver(self, client, lib):
        session = _session(lib)
        for _, lap in session.laps.pick_laps(1).iterlaps():
            _ = lap.telemetry
        _settle()
        assert client.laps() == Counter(_files(CODES, 1))
        assert client.ahead() == _files(CODES[1:], 1)

    def test_leaving_the_order_drops_the_bodies(self, client, lib):
        session = _session(lib)
        _fastest(session, CODES[0])
        _fastest(session, CODES[1])
        _settle()
        assert client.ahead() == _files(CODES[1:4])
        assert first_wave._slots
        _fastest(session, CODES[11])
        assert not first_wave._slots
        assert session._lazy_lone_ahead == {}

    def test_a_missing_file_ahead_is_an_ordinary_failure(self, client, lib, caplog):
        del client.payloads[f"{CODES[4]}/{BEST}_tel.json"]
        session = _session(lib)
        _fastest(session, CODES[0])
        _fastest(session, CODES[1])
        _settle()
        assert "D04" not in caplog.text  # nothing is reported for a lap nobody read
        assert len(_fastest(session, CODES[2])) == wiring.TEL_SAMPLES
        assert len(_fastest(session, CODES[3])) == wiring.TEL_SAMPLES
        assert len(_fastest(session, CODES[4])) == 0
        assert len(_fastest(session, CODES[5])) == wiring.TEL_SAMPLES

    def test_a_wave_and_fetch_all_take_the_bodies(self, client, lib):
        session = _session(lib)
        _fastest(session, CODES[0])
        _fastest(session, CODES[1])
        _settle()
        _ = session.laps.pick_drivers(CODES[2]).telemetry
        assert len(session.fetch_all_laps_telemetry()) == 3 * len(CODES)
        twice = {path for path, count in client.laps().items() if count > 1}
        assert [request for request in client.requested if request[0] in twice] == []
        assert len(client.laps()) == 3 * len(CODES)

    @pytest.mark.parametrize(
        ("key", "value"),
        [("lazy_telemetry_lookahead", 0), ("offline_mode", True), ("ci_mode", True)],
    )
    def test_the_settings_that_turn_it_off(self, client, lib, monkeypatch, key, value):
        session = _session(lib)
        monkeypatch.setitem(get_config()._config, key, value)
        for code in CODES[:4]:
            _fastest(session, code)
        _settle()
        assert client.ahead() == []
        if key == "offline_mode":
            assert not client.laps()  # no request at all

    def test_an_error_in_the_lookahead_does_not_reach_the_lap(self, client, lib, monkeypatch):
        def broken(*_args: Any) -> Any:
            raise TypeError("an unusual laps table")

        monkeypatch.setattr(core, "_personal_best_laps", broken)
        session = _session(lib)
        assert [len(_fastest(session, code)) for code in CODES[:4]] == [wiring.TEL_SAMPLES] * 4
        assert client.laps() == Counter(_files(CODES[:4]))

    def test_a_dropped_session_leaves_no_bodies(self, client, lib):
        session = _session(lib)
        _fastest(session, CODES[0])
        _fastest(session, CODES[1])
        _settle()
        assert client.ahead() == _files(CODES[1:4])
        assert first_wave._slots
        del session
        gc.collect()
        assert not first_wave._slots

    def test_a_dropped_session_keeps_the_bodies_of_another(self, client, lib):
        """An older session of the event, collected late, dropped the newer one's bodies."""
        older = _session(lib)
        _fastest(older, CODES[0])
        _fastest(older, CODES[1])
        _settle()
        first_wave.discard(list(first_wave._slots))
        client.requested.clear()
        newer = _session(lib)
        _fastest(newer, CODES[0])
        _fastest(newer, CODES[1])
        _settle()
        held = set(first_wave._slots)
        assert len(held) == 2
        del older
        gc.collect()
        assert set(first_wave._slots) == held
        for code in CODES[2:4]:
            _fastest(newer, code)
        _settle()
        assert set(client.laps().values()) == {1}

    def test_personal_best_laps_match_pick_fastest(self, client, lib):
        session = _session(lib)
        picked = {
            code: int(session.laps.pick_drivers(code).pick_fastest()["LapNumber"]) for code in CODES
        }
        assert core._personal_best_laps(session.laps, lib) == picked == dict.fromkeys(CODES, BEST)
        assert not client.laps()


def test_personal_best_laps_of_an_unusual_table():
    assert core._personal_best_laps(pd.DataFrame({"Driver": ["VER"]}), "pandas") == {}
    laps = pd.DataFrame(
        {
            "Driver": ["VER", "VER", "HAM", "HAM"],
            "LapTime": pd.to_timedelta([None, 90, 91, 91], unit="s"),
            "LapNumber": [1.0, 2.0, 5.0, 6.0],
            "IsPersonalBest": pd.array([True, True, True, True], dtype=object),
        }
    )
    assert core._personal_best_laps(laps, "pandas") == {"VER": 2, "HAM": 5}  # first of a tie
    assert core._personal_best_laps(laps.assign(LapTime=[1.0, 2.0, 3.0, 4.0]), "pandas") == {}


def test_the_url_is_the_one_the_transport_requests():
    """A slot is keyed by URL: both sides must build it from the first CDN source."""
    session = core.Session(2025, "Bahrain Grand Prix", "Race", enable_cache=False)
    assert session._payload_loader.cdn_manager is cdn.get_cdn_manager()
