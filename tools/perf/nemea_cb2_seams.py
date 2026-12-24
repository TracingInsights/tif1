"""Nemea CB2: how the round's changes work together on polars and on a cold cache.

Each case runs the same child script against two trees (the frozen control and this tree). The
"network" is a local HTTPS server with the jsDelivr layout. It serves the real files of the warm
cache (2025 Bahrain race and qualifying, and the session files of the other rounds) and can answer
403/404/garbage, hang, delay the first byte or limit the link, per file. The child trusts the
server's throwaway certificate, so the production code runs unchanged: first wave, kept-alive
stdlib connections, lookahead, niquests.

Cases (``--cases a,b``; default: all):

- ``loop``: fastest lap of every driver, cold; then every lap; then the same cache in a second,
  offline process (lone laps, one driver, every lap). ``loop_faults``: the same with a 403, a 404, a
  garbage body and one hanging answer among the looked-ahead files.
- ``mixed``: two lone laps, one driver's wave, every lap. ``partial``: a cache that holds the
  session and a few laps; requests of the next process. ``reload``: lone laps before ``load()``.
- ``season``: three rounds in a row, four fastest laps each (season lookahead and lone lookahead).
- ``twins``: two sessions of one race without a cache, one of them collected in the middle of the
  loop. ``pickled``: a session pickled and copied in the middle of the loop.
- ``fork``: laps read in four forked workers in the middle of a cold loop, with a session the
  children inherit (``global``) or receive as a pickle (``pickle``); ``fork_wave``: a few laps of one
  driver at once in a forked worker. ``fork_lock``: a cache write in a child forked inside a write
  transaction of the parent.
- ``exit``: how long the process needs to end with requests in flight; an error in the loop;
  ``close_session()`` in the loop.
- ``slow``: the loop over a slow link (``--link-kbps``) or with a late first byte (``--first-byte``).
- ``proxy``: the loop through an HTTPS proxy.
- ``preload``: ``tif1.utils`` while a notebook's preload thread imports pandas; ``failed_import``: a
  pandas import that fails once.
- ``warm``: lone laps, one driver, every lap from the warm cache, with and without pyarrow imported;
  ``imports``: which big modules each step of a polars script loads.

Usage (on the sandbox, from the tree)::

    env -u TIF1_CACHE_DIR -u TIF1_OFFLINE_MODE python tools/perf/nemea_cb2_seams.py \\
        --control-src $R/control/src --src $C/src --cache $R/cache/warm --cases loop,season

Pitfalls: a case prints ``SAME`` or ``DIFF`` for the values and always prints the requests. The child
must not run in offline mode, or the lookahead is off and every cold case passes for nothing: check
``ahead`` (requests made by lookahead threads) in the output.
"""

from __future__ import annotations

import argparse
import asyncio
import gzip
import json
import os
import shutil
import sqlite3
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from pathlib import Path
from urllib.parse import unquote

PREFIX = "/gh/TracingInsights/"
RACE = "/Bahrain Grand Prix/Race/"
MODULES = ("pandas", "numpy", "pyarrow", "niquests")

# -- child -----------------------------------------------------------------------


def _sig(frame) -> list:
    """Schema and values of a frame (either backend) as a short list."""
    if frame is None:
        return ["None"]
    if hasattr(frame, "hash_rows"):
        rows = int(frame.hash_rows(seed=1).sum()) if frame.width and frame.height else 0
        order = int(frame.hash_rows(seed=1).head(5).sum()) if frame.width and frame.height else 0
        return [type(frame).__name__, frame.height, str(dict(frame.schema)), rows, order]
    import pandas as pd

    hashed = pd.util.hash_pandas_object(frame, index=True).to_numpy()
    return [
        type(frame).__name__,
        len(frame),
        str({c: str(t) for c, t in frame.dtypes.items()}),
        int(hashed.sum()),
        int(hashed[:5].sum()),
    ]


def _light(frame) -> list:
    """Row count and sums of three channels: enough to tell one lap from another."""
    if frame is None or not len(frame):
        return [0]
    return [len(frame), *(round(float(frame[c].sum()), 3) for c in ("RPM", "X", "Distance"))]


def _fastest(session, code):
    lap = session.laps.pick_drivers(code).pick_fastest()
    return None if lap is None else lap.get_car_data()


def _modules() -> str:
    return " ".join(m for m in MODULES if m in sys.modules)


class Child:
    def __init__(self, args) -> None:
        self.lib = args.lib
        self.arg = args.arg
        self.out: dict = {}
        self.ahead = 0
        if args.base:
            pem = Path(args.pem).read_text(encoding="utf-8")
            import wassima

            wassima.generate_ca_bundle = lambda *_a, **_k: pem
            from tif1.cdn import CDNSource, get_cdn_manager

            manager = get_cdn_manager()
            manager.sources = [CDNSource(name="local", base_url=args.base, priority=1)]
            manager._failure_counts = {"local": 0}
            from tif1 import first_wave

            original = first_wave._StdlibClient.get_with_status

            def counted(client, url, timeout):
                if threading.current_thread().name == "tif1-lookahead" and "_tel.json" in url:
                    self.ahead += 1
                return original(client, url, timeout)

            first_wave._StdlibClient.get_with_status = counted
        import tif1

        self.tif1 = tif1

    def session(self, gp="Bahrain Grand Prix", kind="Race", **kwargs):
        return self.tif1.get_session(2025, gp, kind, lib=self.lib, **kwargs)

    def every(self, session) -> list:
        frames = session.fetch_all_laps_telemetry()
        return [[f"{d}/{n}", _sig(frame)] for (d, n), frame in frames.items()]

    # -- cold values

    def loop(self) -> None:
        session = self.session()
        session.load()
        start = time.perf_counter()
        self.out["lone"] = [[d, _sig(_fastest(session, d))] for d in session.drivers]
        self.out["#loop_ms"] = round((time.perf_counter() - start) * 1000)
        self.out["#modules"] = _modules()
        self.out["every"] = self.every(session)

    def second(self) -> None:
        session = self.session()
        session.load()
        order = list(session.drivers)
        self.out["lone"] = [[d, _sig(_fastest(session, d))] for d in order[:3]]
        self.out["driver"] = _sig(session.laps.pick_drivers(order[3]).telemetry)
        self.out["again"] = _sig(session.laps.pick_drivers(order[0]).telemetry)
        self.out["every"] = self.every(session)

    def mixed(self) -> None:
        session = self.session()
        session.load()
        order = list(session.drivers)
        self.out["lone"] = [[d, _sig(_fastest(session, d))] for d in order[:3]]
        self.out["wave"] = _sig(session.laps.pick_drivers(order[3]).telemetry)
        self.out["car_data"] = _sig(session.car_data[order[4]])
        self.out["lone_again"] = _sig(_fastest(session, order[5]))
        self.out["every"] = self.every(session)

    def few(self) -> None:
        session = self.session()
        session.load()
        for code in list(session.drivers)[:3]:
            _fastest(session, code)

    def after_few(self) -> None:
        session = self.session()
        session.load()
        self.out["lone"] = [
            [d, _sig(_fastest(session, d))] for d in list(session.drivers)[: int(self.arg or 4)]
        ]

    def reload(self) -> None:
        session = self.session()
        order = list(session.drivers)
        first = [[d, _sig(_fastest(session, d))] for d in order[:3]]  # no load() yet
        session.load()
        self.out["lone"] = [*first, [order[3], _sig(_fastest(session, order[3]))]]

    def season(self) -> None:
        found = []
        for number in (3, 4, 5):
            session = self.session(number)
            session.load()
            codes = list(session.drivers)[:4]
            found.extend([number, code, _sig(_fastest(session, code))] for code in codes)
        self.out["lone"] = found
        from tif1 import first_wave

        self.out["#slots_left"] = len(first_wave._slots)

    def twins(self) -> None:
        import gc

        first = self.session(enable_cache=False)
        first.load(weather=False, messages=False)
        order = list(first.drivers)
        found = [[d, _sig(_fastest(first, d))] for d in order[:4]]
        second = self.session(enable_cache=False)
        second.load(weather=False, messages=False)
        found += [[d, _sig(_fastest(second, d))] for d in order[:5]]
        del first
        gc.collect()
        found += [[d, _sig(_fastest(second, d))] for d in order[5:12]]
        self.out["lone"] = found

    def pickled(self) -> None:
        import copy
        import pickle

        session = self.session()
        session.load()
        order = list(session.drivers)
        found = [[d, _sig(_fastest(session, d))] for d in order[:3]]
        others = []
        if self.arg == "pickle":
            others = [pickle.loads(pickle.dumps(session)), copy.deepcopy(session)]
        found += [[d, _sig(_fastest(session, d))] for d in order[3:8]]
        self.out["lone"] = found
        for other in others:
            copied = [[d, _sig(_fastest(other, d))] for d in order[:8]]
            event, own = other.event, session.event
            self.out.setdefault("#copies_equal", []).append(
                [copied == found, str(event) == str(own), type(event).__name__]
            )
            self.out["#modules"] = _modules()

    # -- fork

    def fork(self) -> None:
        import faulthandler
        import multiprocessing as mp

        global _SHARED, _BARRIER
        how, _, what = self.arg.partition(":")
        session = self.session()
        session.load()
        order = list(dict.fromkeys(session.laps["Driver"].to_list()))
        for code in order[:4]:
            _fastest(session, code)
        if what.startswith("settled"):  # no request of the parent is under way
            time.sleep(1)
            what = what.removeprefix("settled ")
        context = mp.get_context("fork")
        _BARRIER = context.Barrier(4)
        _SHARED = session if how == "global" else None
        faulthandler.enable()
        laps = list(range(2, 57))
        if what == "wave":
            jobs = [(session if how == "pickle" else None, order[10], [3, 4, 5, 6])]
        else:
            jobs = [
                (session if how == "pickle" else None, code, [lap])
                for lap in laps[:10]
                for code in order[10:14]
            ]
        start = time.perf_counter()
        with context.Pool(1 if what == "wave" else 4, _fork_start) as pool:
            work = _fork_wave if what == "wave" else _fork_lap
            try:
                found = pool.map_async(work, jobs, chunksize=1).get(timeout=22)
            except mp.TimeoutError:
                found = "TIMEOUT"
        self.out["#pool_s"] = round(time.perf_counter() - start, 1)
        self.out["#found"] = found

    def fork_lock(self) -> None:
        """A forked worker's own cache connection after a fork inside a write transaction."""
        from tif1 import cache as module

        parent = module.get_cache()
        payload = {"speed": [1.0] * 100}
        parent.set_telemetry(2025, "x", "Race", "VER", 1, payload)
        if self.arg == "settled":
            time.sleep(1)
        directory = module.hand_over_cache() if self.arg == "handed over first" else None
        reader, writer = os.pipe()
        if (child := os.fork()) == 0:
            module.adopt_cache(directory or str(parent.cache_dir))
            start = time.perf_counter()
            module.get_cache().set_telemetry(2025, "x", "Race", "VER", 2, payload)
            os.write(writer, f"{time.perf_counter() - start:.2f} s".encode())
            os._exit(0)
        os.waitpid(child, 0)
        self.out["#write_in_child"] = os.read(reader, 100).decode()

    def truth(self) -> None:
        session = self.session()
        session.load()
        self.out["laps"] = {
            f"{d}/{n}": _light(f) for (d, n), f in session.fetch_all_laps_telemetry().items()
        }

    # -- exit

    def exit(self) -> None:
        session = self.session()
        session.load()
        order = list(session.drivers)
        for index, code in enumerate(order):
            if index == 3:
                if self.arg == "raise":
                    self.done()
                    raise ValueError("an error in the user's loop")
                if self.arg == "close":
                    from tif1.http_session import close_session

                    close_session()
                    self.out["after_close"] = [[d, _sig(_fastest(session, d))] for d in order[3:7]]
                break
            _fastest(session, code)
        self.done()

    def slow(self) -> None:
        session = self.session()
        session.load()
        codes = list(session.drivers)[: int(self.arg or 20)]
        start = time.perf_counter()
        self.out["lone"] = [[d, _sig(_fastest(session, d))] for d in codes]
        self.out["#loop_s"] = round(time.perf_counter() - start, 2)
        self.out["#modules"] = _modules()

    # -- imports

    def preload(self) -> None:
        # The user's next statement, some milliseconds after ``import tif1``.
        time.sleep(float(self.arg) / 1000)
        try:
            from tif1.utils import to_datetime, to_timedelta

            self.out["value"] = [str(to_timedelta("1:23.456")), str(to_datetime("2025-04-13"))]
        except Exception as e:
            self.out["value"] = f"{type(e).__name__}: {e}"

    def failed_import(self) -> None:
        import importlib.abc

        class Once(importlib.abc.MetaPathFinder):
            left = 1

            def find_spec(self, name, *_):
                if name == "pandas.io.api" and Once.left:
                    Once.left -= 1
                    time.sleep(0.2)
                    raise ImportError("fails once")

        sys.meta_path.insert(0, Once())
        from tif1.core_utils.lazy_import import import_promoted

        results: list = []

        def read() -> None:
            try:
                results.append(import_promoted("pandas").DataFrame.__name__)
            except ImportError as e:
                results.append(str(e))

        threads = [threading.Thread(target=read) for _ in range(3)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(60)
        read()
        self.out["#results"] = sorted(results)

    # -- warm

    def warm(self) -> None:
        if self.arg == "pyarrow":
            import pyarrow as pa  # noqa: F401
        for kind in ("Race", "Qualifying"):
            session = self.session(kind=kind)
            session.load()
            order = list(session.drivers)
            self.out[f"{kind} lone"] = [[d, _sig(_fastest(session, d))] for d in order[:4]]
            self.out[f"{kind} driver"] = _sig(session.laps.pick_drivers(order[5]).telemetry)
            self.out[f"{kind} lap"] = _sig(session.laps.pick_drivers(order[1]).telemetry)
            self.out[f"{kind} every"] = self.every(session)
            again = self.session(kind=kind)
            again.load()
            self.out[f"{kind} walk"] = [
                _sig(lap.telemetry) for _, lap in again.laps.pick_drivers(order[:3]).iterlaps()
            ]

    def imports(self) -> None:
        steps = {}
        session = self.session()
        steps["get_session"] = _modules()
        session.load()
        steps["load"] = _modules()
        for code in list(session.drivers)[:4]:
            _fastest(session, code)
        steps["lone laps"] = _modules()
        _ = session.laps.pick_drivers("NOR").telemetry
        steps["driver"] = _modules()
        _ = session.fetch_all_laps_telemetry()
        steps["every lap"] = _modules()
        if self.arg == "new":  # the control has none of these on polars
            import pickle

            from tif1 import plotting

            title = f"{session.event['EventName']} {session.event.year}"
            steps["event"] = _modules()
            color = plotting.get_driver_color("VER", session=session)
            steps["colour"] = _modules()
            other = pickle.loads(pickle.dumps(session))
            assert f"{other.event['EventName']} {other.event.year}" == title
            assert plotting.get_driver_color("VER", session=other) == color
            assert _sig(_fastest(other, "VER")) == _sig(_fastest(session, "VER"))
            steps["pickled copy"] = _modules()
        self.out["steps"] = steps

    def done(self) -> None:
        self.out["#ahead"] = self.ahead
        self.out["#end"] = time.time()
        print("@@" + json.dumps(self.out), flush=True)
        self.out = {}


_SHARED = None
_BARRIER = None


def _fork_lap(job) -> list:
    session, code, (lap,) = job
    session = _SHARED if session is None else session
    try:
        _BARRIER.wait(5)
    except threading.BrokenBarrierError:
        pass
    start = time.perf_counter()
    found = _light(session.get_driver(code).get_lap(lap).telemetry)
    return [f"{code}/{lap}", found, round(time.perf_counter() - start, 2)]


def _fork_start() -> None:
    """Show where a worker hangs."""
    import faulthandler

    faulthandler.dump_traceback_later(15, exit=False)


def _fork_wave(job) -> list:
    session, code, laps = job
    session = _SHARED if session is None else session
    start = time.perf_counter()
    frame = session.laps.pick_drivers(code).pick_laps(laps).telemetry
    return [code, len(frame), round(time.perf_counter() - start, 2)]


# -- server ----------------------------------------------------------------------


class Files:
    """jsDelivr path -> gzip body, from a warm cache."""

    def __init__(self, cache_dir: str) -> None:
        from tif1.cache import _decode_sqlite_value

        def raw(data) -> bytes:
            value = _decode_sqlite_value(data)
            return value if isinstance(value, bytes) else value.encode()

        path = f"file:{Path(cache_dir).as_posix()}/cache.sqlite?mode=ro"
        conn = sqlite3.connect(path, uri=True)
        self.raw = raw
        self.bodies: dict[str, bytes] = {}
        self.rows: dict[str, bytes] = {}
        for key, data in conn.execute("SELECT key, data FROM cache"):
            year, _, rest = key.partition("/")
            if year.isdigit():
                self.bodies[f"{PREFIX}{year}@main/{unquote(rest)}"] = gzip.compress(raw(data), 6)
        for year, gp, session, driver, lap, data in conn.execute(
            "SELECT year, gp, session, driver, lap, data FROM telemetry_cache"
        ):
            key = f"{PREFIX}{year}@main/{unquote(gp)}/{unquote(session)}/{driver}/{lap}_tel.json"
            self.rows[key] = data
        conn.close()
        self.race = [key for key in self.rows if RACE in key]

    def get(self, key: str) -> bytes | None:
        body = self.bodies.get(key)
        if body is None and key.endswith("_tel.json"):
            data = self.rows.get(key)
            if data is None and RACE not in key and key.split("/")[-3] == "Race":
                # A race without cached telemetry: some lap of Bahrain, the same in both arms.
                data = self.rows[self.race[sum(key.encode()) % len(self.race)]]
            if data is None:
                return None
            body = self.bodies[key] = gzip.compress(b'{"tel":' + self.raw(data) + b"}", 6)
        return body


class Server:
    """An HTTP/1.1 keep-alive server over TLS, with rules per file and a paced link."""

    def __init__(self, files: Files, tls: ssl.SSLContext) -> None:
        self.files, self.tls = files, tls
        self.loop = asyncio.new_event_loop()
        self.rules: dict[str, tuple[str, float]] = {}
        self.first_byte = 0.02
        self.link = 50e6
        self.one_way = 0.0
        self.link_free = 0.0
        self.log: list[str] = []
        self.sent = 0
        self.connects = 0
        self.used = 0
        ready = threading.Event()

        async def begin() -> None:
            main = await asyncio.start_server(self._handle, "127.0.0.1", 0, ssl=tls, backlog=256)
            self.port = main.sockets[0].getsockname()[1]
            relay = await asyncio.start_server(self._relay, "127.0.0.1", 0, backlog=256)
            self.relay_port = relay.sockets[0].getsockname()[1]
            proxy = await asyncio.start_server(self._proxy, "127.0.0.1", 0, backlog=256)
            self.proxy_port = proxy.sockets[0].getsockname()[1]
            ready.set()

        def run() -> None:
            asyncio.set_event_loop(self.loop)
            self.loop.set_exception_handler(lambda *_a: None)
            self.loop.run_until_complete(begin())
            self.loop.run_forever()

        threading.Thread(target=run, daemon=True).start()
        ready.wait()

    def reset(self) -> None:
        self.rules, self.first_byte, self.link, self.one_way = {}, 0.02, 50e6, 0.0
        self.clear()

    def clear(self) -> None:
        self.log, self.sent, self.connects, self.link_free, self.used = [], 0, 0, 0.0, 0

    async def _handle(self, reader, writer) -> None:
        self.connects += 1
        try:
            while line := await reader.readline():
                while await reader.readline() not in (b"\r\n", b"\n", b""):
                    pass
                method, target = line.decode("latin-1").split()[:2]
                key = unquote(target.split("?")[0])
                if method == "GET":  # niquests warms its connections with HEAD
                    self.log.append(key)
                kind, value = self.rules.get(key, ("", 0.0))
                self.used += bool(kind)
                if kind.endswith("once"):
                    self.rules.pop(key, None)
                await asyncio.sleep(value if kind.startswith("hang") else self.first_byte)
                body, status = self.files.get(key), 200
                if kind.startswith("status"):
                    body, status = b"refused", int(value)
                elif kind.startswith("garbage"):
                    body = gzip.compress(b"<html>not json</html>")
                elif body is None:
                    body, status = b"not found", 404
                coding = "Content-Encoding: gzip\r\n" if status == 200 else ""
                head = f"HTTP/1.1 {status} X\r\nContent-Length: {len(body)}\r\n{coding}\r\n"
                writer.write(head.encode())
                if method == "HEAD":
                    await writer.drain()
                    continue
                for at in range(0, len(body), 8192):
                    piece = body[at : at + 8192]
                    now = time.monotonic()
                    self.link_free = max(self.link_free, now) + len(piece) / self.link
                    if self.link_free - now > 0.002:
                        await asyncio.sleep(self.link_free - now)
                    writer.write(piece)
                    self.sent += len(piece)
                    await writer.drain()
        except (OSError, ssl.SSLError, asyncio.IncompleteReadError, ValueError):
            return
        finally:
            writer.close()

    async def _pipe(self, reader, writer, delay: float) -> None:
        queue: asyncio.Queue = asyncio.Queue()

        async def read() -> None:
            try:
                while data := await reader.read(65536):
                    queue.put_nowait((time.monotonic() + delay, data))
            except OSError:
                pass
            queue.put_nowait((time.monotonic() + delay, b""))

        task = asyncio.ensure_future(read())
        try:
            while True:
                due, data = await queue.get()
                await asyncio.sleep(max(0.0, due - time.monotonic()))
                if not data:
                    break
                writer.write(data)
                await writer.drain()
        except OSError:
            pass
        finally:
            task.cancel()
            writer.close()

    async def _relay(self, reader, writer) -> None:
        """The way to the server with ``one_way`` seconds of travel in each direction."""
        up_reader, up_writer = await asyncio.open_connection("127.0.0.1", self.port)
        await asyncio.gather(
            self._pipe(reader, up_writer, self.one_way), self._pipe(up_reader, writer, self.one_way)
        )

    async def _proxy(self, reader, writer) -> None:
        line = await reader.readline()
        while await reader.readline() not in (b"\r\n", b"\n", b""):
            pass
        if not line.startswith(b"CONNECT"):
            writer.close()
            return
        self.log.append("CONNECT")
        writer.write(b"HTTP/1.1 200 OK\r\n\r\n")
        await self._relay(reader, writer)


def _stacks(text: str) -> str:
    """The innermost frames of every stack that faulthandler printed."""
    blocks = text.split("Timeout (")
    return "\n".join("\n".join(b.splitlines()[:16]) for b in [blocks[0][-600:], *blocks[1:3]])


# -- parent ----------------------------------------------------------------------


class Parent:
    def __init__(self, args) -> None:
        self.args = args
        self.arms = {"control": args.control_src, "combined": args.src}
        self.work = Path(tempfile.mkdtemp(prefix="tif1-cb2-"))
        self.pem = self.work / "cert.pem"
        key = self.work / "key.pem"
        subprocess.run(
            [
                *("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2"),
                *("-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1"),
                *("-keyout", str(key), "-out", str(self.pem)),
            ],
            check=True,
            capture_output=True,
        )
        tls = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
        tls.load_cert_chain(self.pem, key)
        tls.set_alpn_protocols(["http/1.1"])
        self.server = Server(Files(args.cache), tls)

    def run(self, arm, case, arg="", *, cache=None, warm=False, relay=False, **env_extra) -> dict:
        self.server.clear()
        env = {k: v for k, v in os.environ.items() if not k.startswith("TIF1_")}
        env.update(
            PYTHONPATH=str(Path(self.arms[arm]).resolve()),
            TIF1_ERGAST_RESULTS="false",
            TIF1_CDN_HEDGE="false",
            HOME=str(self.work),
        )
        own = None
        if warm:
            env.update(TIF1_CACHE_DIR=self.args.cache, TIF1_OFFLINE_MODE="true")
        else:
            own = cache or tempfile.mkdtemp(dir=self.work)
            env["TIF1_CACHE_DIR"] = str(own)
        env.update(env_extra)
        port = self.server.relay_port if relay else self.server.port
        base = "" if warm else f"https://127.0.0.1:{port}/gh/TracingInsights"
        cmd = [sys.executable, str(Path(__file__).resolve()), "--child", case, "--arg", arg]
        cmd += ["--lib", self.args.lib, "--base", base, "--pem", str(self.pem)]
        start = time.time()
        try:
            proc = subprocess.run(
                cmd, capture_output=True, text=True, env=env, check=False, timeout=100
            )
            code, stdout, stderr = proc.returncode, proc.stdout, proc.stderr
        except subprocess.TimeoutExpired as e:
            code, stdout, stderr = "KILLED", (e.stdout or b"").decode(), (e.stderr or b"").decode()
        end = time.time()
        if own is not None and cache is None:
            shutil.rmtree(own, ignore_errors=True)
        lines = [line[2:] for line in stdout.splitlines() if line.startswith("@@")]
        out = json.loads(lines[-1]) if lines else {}
        files = Counter("/".join(k.split("/")[-4:]) for k in self.server.log if k != "CONNECT")
        tel = {k: n for k, n in files.items() if k.endswith("_tel.json")}
        out["#code"] = code
        out["#wall"] = round(end - start, 2)
        out["#exit"] = round(end - out.pop("#end", end), 2)
        out["#rules"] = self.server.used  # 0 where a case sets rules: it proved nothing
        out["#requests"] = {
            "files": len(files),
            "tel": sum(tel.values()),
            "twice": {k: n for k, n in files.items() if n > 1 and "tel.v" not in k},
            "proxy": self.server.log.count("CONNECT"),
            "kB": round(self.server.sent / 1e3),
        }
        out["#stderr"] = stderr[-6000:]
        return out

    def report(self, title: str, runs: dict[str, dict]) -> None:
        values = {arm: {k: v for k, v in r.items() if k[0] != "#"} for arm, r in runs.items()}
        same = values["control"] == values["combined"]
        filled = all(values.values()) or not any(values.values())
        print(f"\n== {title}: {'SAME' if same and filled else 'DIFF'}")
        for arm, run in runs.items():
            notes = {k[1:]: v for k, v in run.items() if k[0] == "#" and k != "#stderr"}
            twice = notes["requests"]["twice"]
            if len(twice) > 12:
                notes["requests"]["twice"] = f"{len(twice)} files"
            print(f"  {arm:8} {json.dumps(notes)[:1500]}")
            if run["#stderr"].strip():
                print("    stderr:", run["#stderr"].strip()[-900:].replace("\n", "\n      "))
        if not same:
            for key in values["control"].keys() | values["combined"].keys():
                left, right = (values[arm].get(key) for arm in ("control", "combined"))
                if left != right:
                    if isinstance(left, list) and isinstance(right, list):
                        at = [i for i, (a, b) in enumerate(zip(left, right)) if a != b][:3]
                        print(f"  {key}: {len(left)} and {len(right)} entries, differ at {at}")
                        left = [left[i] for i in at]
                        right = [right[i] for i in at]
                    print(f"    control  {str(left)[:700]}\n    combined {str(right)[:700]}")
        sys.stdout.flush()

    def pair(self, title, case, arg="", *, setup=None, **kwargs) -> None:
        runs = {}
        for arm in self.arms:
            self.server.reset()
            if setup is not None:
                setup()
            runs[arm] = self.run(arm, case, arg, **kwargs)
        self.report(title, runs)

    # -- the cases

    def path(self, name: str) -> str:
        return f"{PREFIX}2025@main{RACE}{name}"

    def fastest(self) -> list[str]:
        """The files of the fastest laps in loop order, from the control on the warm cache."""
        code = (
            "import tif1;s=tif1.get_session(2025,'Bahrain Grand Prix','Race');s.load();"
            "print(' '.join(f\"{l['Driver']}/{int(l['LapNumber'])}_tel.json\" for d in s.drivers "
            "if (l:=s.laps.pick_drivers(d).pick_fastest()) is not None))"
        )
        env = dict(os.environ, PYTHONPATH=self.args.control_src, TIF1_CACHE_DIR=self.args.cache)
        env.update(TIF1_OFFLINE_MODE="true", TIF1_ERGAST_RESULTS="false")
        done = subprocess.run(
            [sys.executable, "-c", code], env=env, capture_output=True, text=True, check=True
        )
        return done.stdout.split()

    def _with_second(self, title, case, setup=None) -> None:
        caches = {arm: tempfile.mkdtemp(dir=self.work) for arm in self.arms}
        runs = {}
        for arm in self.arms:
            self.server.reset()
            if setup is not None:
                setup()
            runs[arm] = self.run(arm, case, cache=caches[arm])
        self.report(title, runs)
        self.server.reset()
        runs = {
            arm: self.run(arm, "second", cache=caches[arm], TIF1_OFFLINE_MODE="true")
            for arm in self.arms
        }
        self.report(f"{title}, then offline from its cache", runs)

    def case_loop(self) -> None:
        self._with_second("loop", "loop")

    def case_mixed(self) -> None:
        self._with_second("mixed", "mixed")

    def case_loop_faults(self) -> None:
        files = self.fastest()

        def setup() -> None:
            self.server.rules = {
                self.path(files[4]): ("status once", 403),
                self.path(files[6]): ("status", 404),
                self.path(files[8]): ("garbage once", 0),
                self.path(files[10]): ("hang once", 5.0),
                self.path(files[12]): ("status once", 503),
            }

        self._with_second("loop with 403, 404, garbage, a 5 s answer and 503", "loop", setup)

    def case_partial(self) -> None:
        for count in ("3", "4", "6"):
            caches = {arm: tempfile.mkdtemp(dir=self.work) for arm in self.arms}
            self.server.reset()
            for arm in self.arms:
                self.run(arm, "few", cache=caches[arm])
            runs = {arm: self.run(arm, "after_few", count, cache=caches[arm]) for arm in self.arms}
            self.report(f"partial cache, {count} fastest laps", runs)

    def case_reload(self) -> None:
        caches = {arm: tempfile.mkdtemp(dir=self.work) for arm in self.arms}
        self.server.reset()
        for arm in self.arms:
            self.run(arm, "few", cache=caches[arm])
        runs = {arm: self.run(arm, "reload", cache=caches[arm]) for arm in self.arms}
        self.report("partial cache, three lone laps, load(), one more", runs)

    def case_season(self) -> None:
        self.pair("season loop", "season")

    def case_twins(self) -> None:
        self.pair("two sessions of one race", "twins")

    def case_pickled(self) -> None:
        self.server.reset()
        runs = {"control": self.run("control", "pickled")}
        self.server.reset()
        runs["combined"] = self.run("combined", "pickled", "pickle")
        self.report("pickled in the loop", runs)

    def case_fork(self) -> None:
        self.server.reset()
        truth = self.run("control", "truth", warm=True)["laps"]
        for arm, label in (
            ("control", "global"),
            ("combined", "global"),
            ("combined", "pickle"),
            ("combined", "pickle:settled "),
        ):
            how, _, state = label.partition(":")
            self.server.reset()
            self.server.one_way = 0.015
            self.server.first_byte = 0.005
            run = self.run(arm, "fork", f"{how}:{state}lap", relay=True)
            found = run.pop("#found", None)
            print(f"\n== fork, single laps, {state}{how} session, {arm}")
            if isinstance(found, list):
                owner = {tuple(v): k for k, v in truth.items()}
                wrong = [
                    [name, "is", owner.get(tuple(got), got), seconds]
                    for name, got, seconds in found
                    if got != truth.get(name)
                ]
                print(f"  {len(found)} laps, {len(wrong)} wrong: {wrong[:12]}")
                print("  slowest lap", max(s for _n, _g, s in found), "s")
            else:
                print("  ", found)
            print("  ", json.dumps({k: v for k, v in run.items() if k != "#stderr"})[:600])
            print("   stderr:", _stacks(run["#stderr"]))
            sys.stdout.flush()

    def case_fork_lock(self) -> None:
        for state in ("", "settled", "handed over first"):
            run = self.run("combined", "fork_lock", state, TIF1_SQLITE_TIMEOUT="5")
            print(f"\n== write in a forked child ({state or 'fork right after a write'}):", end=" ")
            print(run.get("#write_in_child"), run["#stderr"][-400:], flush=True)

    def case_fork_wave(self) -> None:
        for arm, how in (("control", "global"), ("combined", "pickle")):
            self.server.reset()
            run = self.run(arm, "fork", f"{how}:wave")
            print(f"\n== fork, four laps at once, {how} session, {arm}: {run.get('#found')}")
            print("   stderr:", _stacks(run["#stderr"]))
            sys.stdout.flush()

    def case_exit(self) -> None:
        files = self.fastest()

        def setup() -> None:
            for name in files[3:]:
                self.server.rules[self.path(name)] = ("hang", 8.0)

        self.pair("exit with requests in flight", "exit", setup=setup)
        self.pair("an error in the loop", "exit", "raise", setup=setup)
        self.pair("close_session() in the loop", "exit", "close")

    def case_slow(self) -> None:
        for kbps in self.args.link_kbps:

            def setup(rate=kbps) -> None:
                self.server.link, self.server.first_byte = rate * 125.0, 0.05

            self.pair(f"slow link, {kbps} kbit/s, 20 laps", "slow", setup=setup)

    def case_late(self) -> None:
        def setup() -> None:
            self.server.rules = {
                self.path(name): ("hang", self.args.first_byte) for name in self.fastest()
            }

        self.pair(f"first byte after {self.args.first_byte} s, 6 laps", "slow", "6", setup=setup)

    def case_proxy(self) -> None:
        url = f"http://127.0.0.1:{self.server.proxy_port}"
        self.pair("through a proxy", "slow", "8", HTTPS_PROXY=url, https_proxy=url)

    def case_preload(self) -> None:
        for arm in self.arms:
            found: Counter = Counter()
            for delay in range(0, 200, 10):
                run = self.run(arm, "preload", str(delay), TIF1_PRELOAD_IMPORTS="1")
                found[str(run.get("value"))[:110]] += 1
            print(f"\n== tif1.utils 0 to 190 ms after import tif1, {arm}: {dict(found)}")

    def case_failed_import(self) -> None:
        self.pair("pandas import that fails once", "failed_import")

    def case_warm(self) -> None:
        self.pair("warm", "warm", warm=True)
        self.pair("warm, pyarrow imported", "warm", "pyarrow", warm=True)

    def case_imports(self) -> None:
        for arm, arg in (("control", ""), ("combined", "new")):
            run = self.run(arm, "imports", arg, warm=True)
            print(f"\n== imports, {arm}: {json.dumps(run.get('steps'))}\n{run['#stderr'][-900:]}")
            sys.stdout.flush()


def main() -> None:
    names = [name[5:] for name in dir(Parent) if name.startswith("case_")]
    parser = argparse.ArgumentParser(description="see the module docstring")
    parser.add_argument("--child")
    parser.add_argument("--arg", default="")
    parser.add_argument("--base", default="")
    parser.add_argument("--pem", default="")
    parser.add_argument("--lib", default="polars", choices=["pandas", "polars"])
    parser.add_argument("--control-src")
    parser.add_argument("--src")
    parser.add_argument("--cache")
    parser.add_argument("--cases", default=",".join(names))
    parser.add_argument("--link-kbps", type=int, nargs="+", default=[1000, 4000])
    parser.add_argument("--first-byte", type=float, default=3.5)
    args = parser.parse_args()
    if args.child:
        child = Child(args)
        getattr(child, args.child)()
        if child.out:
            child.done()
        return
    parent = Parent(args)
    try:
        for name in args.cases.split(","):
            start = time.time()
            getattr(parent, f"case_{name}")()
            print(f"[{name}: {time.time() - start:.0f} s]", flush=True)
    finally:
        shutil.rmtree(parent.work, ignore_errors=True)


if __name__ == "__main__":
    main()
