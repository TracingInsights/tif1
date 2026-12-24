"""Pickling, copying and plotting lookups of sessions and their objects (Nemea NM12).

``pickle.dumps`` of a session, and of every pandas object bound to one, failed
on the session's locks. The tests run on a cache seeded from the performance
gate's payload bundle (2025 Bahrain race); the ones that matter most unpickle
in a fresh interpreter, which has neither this process' memory nor its
configuration.
"""

from __future__ import annotations

import copy
import importlib.util
import json
import os
import pickle
import subprocess
import sys
import threading
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

import tif1
from tif1 import cache as cache_module
from tif1 import plotting
from tif1.cache import Cache, adopt_cache, hand_over_cache
from tif1.fastf1_compat import Cache as FastF1Cache

LIBS = ("pandas", "polars")
SEEDED_LAPS = (1, 2, 3, 4)

_CHILD = r"""
import pickle
import socket
import sys


def _no_network(*_args, **_kwargs):
    raise OSError("network is blocked in this test")


socket.getaddrinfo = _no_network

with open(sys.argv[1], "rb") as handle:
    objects = pickle.load(handle)
session = objects["session"]


def plain(frame):
    return frame.base_class_view


out = {
    "first": plain(objects["first"].get_telemetry()),
    "second": plain(objects["second"].get_telemetry()),
    "laps": plain(session.laps),
    "results": plain(session.results),
    "driver_laps": len(session.get_driver("VER").laps),
    "bound": session.laps.session is session and objects["first"].session is session,
}
from tif1 import cache, plotting

out["color"] = plotting.get_driver_color("VER", session=session)
out["cache_dir"] = str(cache.get_cache().cache_dir)
out["pandas"] = "pandas" in sys.modules
with open(sys.argv[2], "wb") as handle:
    pickle.dump(out, handle)
"""


def _gate_module() -> Any:
    path = Path(__file__).resolve().parents[2] / "tools" / "perf" / "perf_gate.py"
    spec = importlib.util.spec_from_file_location("tif1_perf_gate_nm12", path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # its dataclasses look their module up
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def seeded_dir(tmp_path_factory):
    """A cache with the race's session files and the first laps of VER."""
    import meteorjson as orjson

    manifest, area = _gate_module().read_bundle()
    directory = tmp_path_factory.mktemp("nm12_cache")
    cache = Cache(cache_dir=directory)
    for key, offset, length in manifest["json"]:
        cache.set_raw(key, area[offset : offset + length])
    for year, gp, session, driver, lap, offset, length in manifest["telemetry"]:
        if session == "Race" and driver == "VER" and lap in SEEDED_LAPS:
            payload = orjson.loads(area[offset : offset + length])
            cache.set_telemetry(year, gp, session, driver, lap, payload)
    cache.close()
    return directory


@pytest.fixture
def seeded(seeded_dir, monkeypatch):
    """Point this process at the seeded cache."""
    config = tif1.get_config()
    monkeypatch.setitem(config._config, "cache_dir", str(seeded_dir))
    monkeypatch.setitem(config._config, "offline_mode", True)
    cache_module.clear_lap_cache()
    yield seeded_dir
    cache_module.clear_lap_cache()


@pytest.fixture(params=LIBS)
def lib(request):
    if request.param == "polars":
        pytest.importorskip("polars")
    return request.param


def _session(lib: str, *, load: bool = True) -> Any:
    session = tif1.get_session(2025, "Bahrain Grand Prix", "Race", lib=lib)
    if load:
        session.load(telemetry=False)
    return session


def _lap(session: Any, number: int) -> Any:
    return session.get_driver("VER").get_lap(number)


def _assert_same(left: Any, right: Any) -> None:
    if isinstance(left, pd.DataFrame):
        pd.testing.assert_frame_equal(left, right)
    else:
        from polars.testing import assert_frame_equal

        assert_frame_equal(left, right)


def _round_trip(obj: Any) -> Any:
    return pickle.loads(pickle.dumps(obj))


def test_a_new_process_reads_the_laps_telemetry_from_the_cache(seeded, lib, tmp_path):
    session = _session(lib)
    objects = {"session": session, "first": _lap(session, 2), "second": _lap(session, 3)}
    source, target = tmp_path / "in.pkl", tmp_path / "out.pkl"
    source.write_bytes(pickle.dumps(objects))

    # The directory was set in code: the new process has another default.
    env = {k: v for k, v in os.environ.items() if not k.startswith("TIF1_")}
    env |= {"HOME": str(tmp_path), "USERPROFILE": str(tmp_path), "TIF1_OFFLINE_MODE": "true"}
    env |= {"LOCALAPPDATA": str(tmp_path), "TIF1_ERGAST_RESULTS": "false"}
    env["PYTHONPATH"] = str(Path(tif1.__file__).parents[1])
    done = subprocess.run(
        [sys.executable, "-c", _CHILD, str(source), str(target)],
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=120,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    out = pickle.loads(target.read_bytes())

    assert Path(out["cache_dir"]) == seeded
    for name, number in (("first", 2), ("second", 3)):
        expected = _lap(session, number).get_telemetry().base_class_view
        assert len(expected) > 100
        assert {"Date", "SessionTime"} <= set(expected.columns)
        _assert_same(out[name], expected)
    _assert_same(out["laps"], session.laps.base_class_view)
    _assert_same(out["results"], session.results.base_class_view)
    assert out["driver_laps"] == len(session.get_driver("VER").laps)
    assert out["bound"]
    assert out["color"] == plotting.get_driver_color("VER", session=session)
    assert out["pandas"] is (lib == "pandas")


def test_pandas_objects_keep_their_session(seeded):
    session = _session("pandas")
    lap = _lap(session, 2)
    for obj in (session.laps, lap, lap.telemetry, session.results, session.results.iloc[0]):
        copied = _round_trip(obj)
        assert type(copied) is type(obj)
        assert copied.equals(obj)
        assert copied.session is not session
        assert copied.session.event_name == "Bahrain Grand Prix"
        assert copied.session.laps.session is copied.session


def test_pickled_driver_answers_lap_lookups(seeded):
    driver = _session("pandas").get_driver("VER")
    _ = driver.laps
    copied = _round_trip(driver)
    assert copied.driver == "VER"
    assert copied.laps.equals(driver.laps)
    assert copied.get_lap(2).telemetry.equals(driver.get_lap(2).telemetry)


def test_session_pickles_in_every_state(seeded, lib):
    unloaded = _round_trip(_session(lib, load=False))
    assert unloaded._laps is None
    assert len(unloaded.laps)

    session = _session(lib, load=False)
    session.load()  # the memo holds cache sources or pending laps
    _ = session.car_data
    _ = session.t0_date
    session.label = "mine"
    copied = _round_trip(session)
    assert copied.label == "mine"
    assert (copied.year, copied.gp, copied.session, copied.lib) == (
        session.year,
        session.gp,
        session.session,
        session.lib,
    )
    assert copied.t0_date == session.t0_date
    assert copied.drivers == session.drivers
    assert copied._memo.frame_adopter.__self__ is copied


def test_fetched_payloads_travel_until_the_laps_table_is_loaded(seeded):
    session = _session("pandas", load=False)
    _ = session.drivers
    assert session._laps is None
    payloads = dict(session._memo.items("json"))
    assert payloads
    assert dict(_round_trip(session)._memo.items("json")) == payloads
    _ = session.laps
    assert not _round_trip(session)._memo.items("json")


def test_url_encoded_names_survive():
    session = tif1.core.Session(2024, "São Paulo Grand Prix", "Sprint Qualifying", lib="pandas")
    copied = _round_trip(session)
    assert (copied.gp, copied.session) == (session.gp, session.session)
    assert copied.event_name == "São Paulo Grand Prix"


def test_deepcopy_is_independent_and_copy_shares(seeded, lib):
    session = _session(lib)
    deep = copy.deepcopy(session)
    assert deep.laps is not session.laps
    assert deep.laps.session is deep
    assert session.laps.session is session
    assert len(_lap(deep, 2).get_telemetry()) == len(_lap(session, 2).get_telemetry())

    shallow = copy.copy(session)
    assert shallow.laps is session.laps
    assert shallow._memo is session._memo
    assert session.laps.session is session


def test_uncached_session_names_no_directory(seeded):
    session = tif1.get_session(2025, "Bahrain Grand Prix", "Race", enable_cache=False)
    cache_module.get_cache()
    assert session.__getstate__()["cache_dir"] is None
    assert _round_trip(session).enable_cache is False


class TestCacheHandOver:
    def test_pending_writes_are_committed(self):
        assert hand_over_cache() is None
        cache = cache_module.get_cache()
        cache.set("2025/x/y/drivers.json", {"drivers": []})
        assert hand_over_cache() == str(cache.cache_dir)
        assert cache._pending_writes == 0

    def test_an_open_cache_is_kept(self, seeded_dir):
        cache = cache_module.get_cache()
        adopt_cache(str(seeded_dir))
        assert cache_module.get_cache() is cache

    def test_a_configured_directory_is_kept(self, seeded_dir, tmp_path, monkeypatch):
        monkeypatch.setitem(tif1.get_config()._config, "cache_dir", str(tmp_path))
        adopt_cache(str(seeded_dir))
        assert cache_module._cache is None

    def test_a_missing_directory_is_ignored(self, tmp_path):
        adopt_cache(str(tmp_path / "gone"))
        assert cache_module._cache is None
        assert not (tmp_path / "gone").exists()

    def test_a_default_process_opens_the_directory(self, seeded_dir):
        adopt_cache(str(seeded_dir))
        assert cache_module.get_cache().cache_dir == seeded_dir

    def test_a_forked_child_opens_its_own_connection(self, monkeypatch):
        parent = cache_module.get_cache()
        parent.set("2025/x/y/drivers.json", {"drivers": []})
        monkeypatch.setattr(cache_module, "_inherited_caches", [])
        monkeypatch.setattr(parent, "_connection_pid", -1)
        pending = parent._pending_writes
        hand_over_cache()  # the parent's transaction is not the child's to commit
        assert parent._pending_writes == pending
        adopt_cache(str(parent.cache_dir))
        own = cache_module.get_cache()
        assert own is not parent
        assert own.cache_dir == parent.cache_dir
        assert cache_module._inherited_caches == [parent]
        assert parent.conn is not None


_FORKED = """
import json, os, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from tif1 import async_fetch, cache as cache_module, core, events, first_wave, http_session
from tif1 import ocsp_cache, payload_loader, session_bundle, session_lookahead
from tif1.cache import Cache, adopt_cache

folder = sys.argv[1]
cache_module._cache = cache = Cache(Path(folder))
cache.conn.execute("PRAGMA busy_timeout = 4000")
async_fetch._executor = pool = ThreadPoolExecutor(1)
pool.submit(int).result()  # its thread idles, and is not in the child
http_session._shared_session = session = object()
first_wave._slots["url"] = first_wave._Slot(0.0)
first_wave._slots_lock.acquire()  # as another thread may hold it
others = [
    (cache_module, "_cache_lock"),
    (cache_module, "_frame_writers_lock"),
    (cache_module, "_DECOMPRESS_POOL_LOCK"),
    (core, "_FRAME_MATERIALIZATION_LOCK"),
    (core, "_LAZY_STREAM_WRITES_LOCK"),
    (http_session, "_metrics_lock"),
    (ocsp_cache, "_lock"),
    (session_bundle, "_lock"),
    (session_lookahead, "_lock"),
    (events, "_year_schedules_lock"),
    (payload_loader, "_url_loader_lock"),
]
for module, name in others:
    getattr(module, name).acquire()
cache_module._frame_writers.append(threading.Thread())
cache.set("before", {"a": 1})  # a write that waits for its commit
read, write = os.pipe()
if os.fork() == 0:
    locks = [name for module, name in others if not getattr(module, name).acquire(timeout=1)]
    for module, name in others:
        getattr(module, name).release()
    if sys.argv[2] == "adopt":  # the child unpickles a session
        adopt_cache(folder)
    child = cache_module.get_cache()  # or makes its own
    child.conn.execute("PRAGMA busy_timeout = 4000")
    start = time.monotonic()
    child.set("child", {"b": 2})
    answer = {
        "seconds": time.monotonic() - start,
        "own cache": child is not cache,
        "sees": [child.get("before"), child.get("child")],
        "pool": async_fetch._get_executor().submit(lambda: 7).result(10),
        "session": http_session._shared_session is None,
        "slots": len(first_wave._slots),
        "slot lock": first_wave._slots_lock.acquire(timeout=1),
        "locked": locks,
        "writers": len(cache_module._frame_writers),
        "pending": child._pending_writes,
    }
    os.write(write, json.dumps(answer).encode())
    os._exit(0)
os.close(write)
print(os.read(read, 10_000).decode())
os.wait()
for module, name in others:
    getattr(module, name).release()
cache.set("after", {"c": 3})
print(json.dumps([cache.get("child"), cache.get("after"), http_session._shared_session is session]))
sys.stdout.flush()
os._exit(0)
"""


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork")
@pytest.mark.parametrize("first", ["adopt", "get"])
def test_a_forked_child_shares_no_pool_connection_or_lock(tmp_path, first):
    """The default start method of Linux up to Python 3.13: workers hung or waited 30 s."""
    done = subprocess.run(
        [sys.executable, "-W", "ignore", "-c", _FORKED, str(tmp_path / "cache"), first],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr[-2000:]
    child, parent = map(json.loads, done.stdout.splitlines())
    assert child.pop("seconds") < 2
    assert child == {
        "own cache": True,
        "sees": [{"a": 1}, {"b": 2}],
        "pool": 7,
        "session": True,
        "slots": 0,
        "slot lock": True,
        "locked": [],
        "writers": 0,
        "pending": 0,
    }
    assert parent == [{"b": 2}, {"c": 3}, True]


class TestForkHooks:
    """The hooks around a fork, called here without one."""

    def test_two_threads_that_fork_together_release_the_cache(self):
        cache = cache_module.get_cache()
        inside, forked = threading.Event(), threading.Event()

        def first():
            cache_module._commit_before_fork()
            inside.set()
            forked.wait(5)
            cache_module._release_after_fork()

        thread = threading.Thread(target=first)
        thread.start()
        assert inside.wait(5)
        threading.Timer(0.05, forked.set).start()
        cache_module._commit_before_fork()  # waits for the other one
        cache_module._release_after_fork()
        thread.join(5)
        assert cache._sqlite_lock.acquire(timeout=1)
        cache._sqlite_lock.release()

    def test_a_fork_does_not_wait_for_a_busy_cache(self, monkeypatch):
        """A reader that holds the cache can itself wait for a lock the fork holds."""
        cache = cache_module.get_cache()
        monkeypatch.setattr(cache_module, "_FORK_LOCK_WAIT_S", 0.01)
        with cache._sqlite_lock:
            cache_module._commit_before_fork()
            cache_module._release_after_fork()
            assert cache._sqlite_lock.locked()  # still the reader's

    def test_the_first_access_in_a_child_opens_the_same_directory(self, monkeypatch):
        parent = cache_module.get_cache()
        monkeypatch.setattr(cache_module, "_cache", None)
        monkeypatch.setattr(cache_module, "_forked_parent", parent)
        assert hand_over_cache() == str(parent.cache_dir)
        own = cache_module.get_cache()
        assert own is not parent
        assert (own.cache_dir, own._commit_interval) == (parent.cache_dir, 1)
        assert cache_module._forked_parent is None
        own.close()

    def test_unread_rows_of_an_inherited_session_move_to_the_child_s_cache(self, monkeypatch):
        parent = cache_module.get_cache()
        source = cache_module.LazyDriverFrameSource(parent, 2025, "x", "R", "VER", [1])
        assert source._cache is parent
        source._prefetched = cache_module._PrefetchedRow(None, ("the parent's cache",))
        source._prefetched.pid = -1  # read ahead by the parent
        monkeypatch.setattr(cache_module, "_cache", None)
        monkeypatch.setattr(cache_module, "_forked_parent", parent)
        monkeypatch.setattr(cache_module, "_inherited_caches", [parent])
        with pytest.raises(KeyError):  # no such row, looked up in the own cache
            source._load()
        own = cache_module.get_cache()
        assert source._cache is own is not parent
        own.close()

    def test_enable_cache_in_a_child_uses_the_new_directory(self, monkeypatch, tmp_path):
        parent = cache_module.get_cache()
        monkeypatch.setattr(cache_module, "_cache", None)
        monkeypatch.setattr(cache_module, "_forked_parent", parent)
        monkeypatch.setattr(tif1.get_config(), "_config", dict(tif1.get_config()._config))
        for name in ("_cache_dir", "_disable_depth", "_enable_cache_before_disable"):
            monkeypatch.setattr(FastF1Cache, name, getattr(FastF1Cache, name))
        own = FastF1Cache.enable_cache(tmp_path / "new")
        assert Path(own.cache_dir) == tmp_path / "new"
        own.close()


class TestPolarsPlotting:
    @pytest.mark.usefixtures("seeded")
    def test_same_answers_as_pandas(self):
        pytest.importorskip("polars")
        frames, natives = _session("pandas"), _session("polars")
        expected = plotting._get_driver_team_mapping(frames)
        assert len(expected.drivers) == 20
        assert plotting._get_driver_team_mapping(natives) == expected
        style = ["color", "linestyle", "marker"]
        for code in ("VER", "NOR"):
            assert plotting.get_driver_color(code, session=natives) == plotting.get_driver_color(
                code, session=frames
            )
            assert plotting.get_driver_style(code, style, natives) == plotting.get_driver_style(
                code, style, frames
            )
        assert plotting.get_team_color("ferrari", session=natives) == plotting.get_team_color(
            "ferrari", session=frames
        )

    @pytest.mark.usefixtures("seeded")
    def test_drivers_table_fallback(self):
        pytest.importorskip("polars")

        class WithoutResults:
            results = None

            def __init__(self, session: Any) -> None:
                self.drivers_df = session.drivers_df

        rows = plotting._iter_session_rows(WithoutResults(_session("polars")))
        assert rows == plotting._iter_session_rows(WithoutResults(_session("pandas")))
        assert len(rows) == 20

    def test_empty_frames_give_no_rows(self):
        pl = pytest.importorskip("polars")

        class Empty:
            results = pl.DataFrame({"Abbreviation": []})
            drivers_df = pl.DataFrame({"Driver": []})

        assert plotting._iter_session_rows(Empty()) == []
