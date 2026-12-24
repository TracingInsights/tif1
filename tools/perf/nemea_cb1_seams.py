"""How the Nemea changes work together on a pandas session, compared with the control.

    python tools/perf/nemea_cb1_seams.py [SCENARIO ...] [--verbose]

Runs every scenario in a fresh process, once with ``--control`` (default ``$R/control/src``) and once
with ``--candidate`` (default ``$C/src``) as PYTHONPATH, and prints the answers that differ. An answer is a
digest of a frame (class, columns, dtypes, array classes, values), a number or the name of an exception.
Keys that start with ``_`` are information only (row reads, payload reads, warnings).

It needs the warm cache in ``$TIF1_CACHE_DIR`` (2025 Bahrain race with telemetry). The shared cache is only
read: scenarios that damage or write a cache work on a small copy in ``--work``, which is deleted.

Pitfalls: a scenario is one process, because the lap cache and the parsed payload cache are shared by all
sessions of a process. The ``threads`` counts vary from run to run.
"""

# ruff: noqa: ARG005, B023, PTH101
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import logging
import os
import pickle
import random
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import traceback
import warnings
from collections import Counter
from pathlib import Path
from typing import Any

GP = "Bahrain%20Grand%20Prix"
DRIVER_TABLE = "telemetry_frames_drv"
FEW = ("VER", "NOR", "LEC", "PIA")
SCENARIOS: dict[str, Any] = {}
READS: Counter[str] = Counter()


def scenario(function: Any) -> Any:
    SCENARIOS[function.__name__] = function
    return function


# -- helpers of a scenario process ---------------------------------------------


def digest(frame: Any) -> str:
    """Class, columns, dtypes, array classes, index and values of a frame."""
    import numpy as np
    import pandas as pd

    if not isinstance(frame, pd.DataFrame):
        return repr(frame)[:80]
    h = hashlib.blake2b(digest_size=8)
    h.update(repr((type(frame).__name__, list(frame.columns), len(frame))).encode())
    h.update(repr((type(frame.index).__name__, list(frame.index[:3]))).encode())
    for position in range(frame.shape[1]):
        array = frame.iloc[:, position].array
        h.update(repr((type(array).__name__, str(array.dtype))).encode())
        values = np.asarray(array, dtype=None if array.dtype.kind in "fmMbi" else object)
        if values.dtype == object:
            h.update(repr(values.tolist()).encode())
        else:
            h.update(values.tobytes())
    return f"{len(frame)}:{h.hexdigest()}"


def attempt(function: Any) -> Any:
    try:
        result = function()
    except Exception as e:
        where = traceback.extract_tb(e.__traceback__)[-1]
        return f"{type(e).__name__}: {str(e)[:70]} @{Path(where.filename).name}"
    import pandas as pd

    return digest(result) if isinstance(result, pd.DataFrame) else result


def count_reads() -> None:
    from tif1.cache import Cache

    for name in ("stream_telemetry_frame_rows", "get_telemetry", "prefetch_telemetry_frame_rows"):
        real = getattr(Cache, name)

        def counted(self: Any, *args: Any, _real: Any = real, _name: str = name, **kwargs: Any):
            READS[_name] += 1
            return _real(self, *args, **kwargs)

        setattr(Cache, name, counted)


def reads() -> str:
    text = f"rows {READS['stream_telemetry_frame_rows']} payloads {READS['get_telemetry']}"
    READS.clear()
    return text


def session(*, load: bool = True, **options: Any) -> Any:
    import tif1

    s = tif1.get_session(2025, "Bahrain Grand Prix", "Race", lib="pandas")
    if load:
        s.load(weather=False, messages=False, **options)
    return s


def lap_of(s: Any, driver: str, number: int) -> Any:
    laps = s.laps
    return laps[(laps["Driver"] == driver) & (laps["LapNumber"] == number)].iloc[0]


def tel(s: Any, driver: str, number: int) -> Any:
    return lap_of(s, driver, number).telemetry


def fastest(s: Any, driver: str) -> Any:
    return s.laps.pick_drivers(driver).pick_fastest()


def codes(s: Any) -> list[str]:
    return list(dict.fromkeys(str(code) for code in s.laps["Driver"]))


def make_cache(
    folder: Path,
    drivers: tuple[str, ...] | None = FEW,
    *,
    rows: bool = True,
    payloads: bool = True,
    laps: bool = True,
) -> Path:
    """A copy of the race in the warm cache, limited to ``drivers``."""
    source = Path(os.environ["CB1_WARM"]) / "cache.sqlite"
    folder.mkdir(parents=True)
    conn = sqlite3.connect(folder / "cache.sqlite")
    old = sqlite3.connect(f"file:{source}?mode=ro", uri=True)
    for (sql,) in old.execute("SELECT sql FROM sqlite_master WHERE type='table'").fetchall():
        conn.execute(sql)
    version = old.execute("PRAGMA user_version").fetchone()[0]
    conn.execute(f"PRAGMA user_version = {version}")

    def move(table: str, where: str, params: tuple[Any, ...]) -> None:
        for row in old.execute(f"SELECT * FROM {table} WHERE {where}", params):
            conn.execute(f"INSERT INTO {table} VALUES ({','.join('?' * len(row))})", row)

    move("cache", "key LIKE ? OR key LIKE 'stats/2025/%'", (f"2025/{GP}/Race/%",))
    where, params = "session = 'Race' AND year = 2025 AND gp = ?", (GP,)
    if laps:
        move("laps_frames", where, params)
    if drivers is not None:
        where += f" AND driver IN ({','.join('?' * len(drivers))})"
        params = (*params, *drivers)
    if payloads:
        move("telemetry_cache", where, params)
    if rows:
        move(DRIVER_TABLE, where, params)
    conn.commit()
    conn.close()
    old.close()
    return folder


def use(folder: Path) -> None:
    os.environ["TIF1_CACHE_DIR"] = str(folder)


def sql(folder: Path, statement: str, params: tuple[Any, ...] = ()) -> None:
    conn = sqlite3.connect(folder / "cache.sqlite")
    conn.execute(statement, params)
    conn.commit()
    conn.close()


def work(name: str) -> Path:
    return Path(os.environ["CB1_WORK"]) / name


# -- scenarios -----------------------------------------------------------------


def _edit_gears(frame: Any) -> str:
    """What a script does to clean a channel, in place."""
    frame.loc[0:200, "nGear"] = 0
    frame["DRS"].to_numpy()[:] = 99
    return digest(frame)


@scenario
def poison() -> dict[str, Any]:
    """A lap read before ``load()`` is edited; another session of the process loads and reads it."""
    out: dict[str, Any] = {}
    first = session(load=False)
    lap = fastest(first, "VER")
    frame = lap.telemetry
    out["clean"] = digest(frame)
    _edit_gears(frame)
    READS.clear()
    second = session()
    again = fastest(second, "VER").telemetry
    out["loaded session, same lap"] = digest(again)
    out["loaded session, gears"] = [int(again["nGear"].min()), int(again["DRS"].max())]
    out["_reads"] = reads()
    third = session(load=False)
    out["_unloaded session, same lap"] = digest(fastest(third, "VER").telemetry)
    return out


@scenario
def poison_same_session() -> dict[str, Any]:
    """The lap is edited in one session that loads later; and a payload-built eager batch."""
    out: dict[str, Any] = {}
    folder = make_cache(work("norows"), rows=False)
    use(folder)
    first = session(load=False)
    refs = [("VER", int(fastest(first, "VER")["LapNumber"])), ("NOR", 20)]
    first._frames = first._prefetch_telemetry_payloads(refs, ultra_cold=False)
    first._frames_from_payloads(first._frames, {})
    from tif1.cache import get_cache

    frames = {ref: tel(first, *ref) for ref in refs}
    for driver in FEW[:2]:
        _ = first.laps.pick_drivers(driver).telemetry
    get_cache().flush()
    for frame in frames.values():
        _edit_gears(frame)
    # the rows are written from clean payload frames of a separate process here
    donor = sqlite3.connect(f"file:{os.environ['CB1_WARM']}/cache.sqlite?mode=ro", uri=True)
    for row in donor.execute(
        f"SELECT * FROM {DRIVER_TABLE} WHERE session='Race' AND driver IN ('VER','NOR')"
    ).fetchall():
        sql(folder, f"INSERT OR REPLACE INTO {DRIVER_TABLE} VALUES (?,?,?,?,?,?)", row)
    second = session()
    for ref in refs:
        frame = tel(second, *ref)
        out[f"{ref[0]} gears"] = [int(frame["nGear"].min()), int(frame["DRS"].max())]
        out[f"{ref[0]} frame"] = digest(frame)
    return out


@scenario
def poison_columns() -> dict[str, Any]:
    """The channels whose edit, in a lap read before ``load()``, reaches a later loaded session."""
    from tif1.cache import clear_lap_cache, get_cache

    leaks: dict[str, list[str]] = {}
    for driver in FEW:
        want = digest(fastest(session(), driver).telemetry)
        columns = list(fastest(session(load=False), driver).telemetry.columns)
        for column in columns:
            get_cache().invalidate("memory")
            clear_lap_cache()
            frame = fastest(session(load=False), driver).telemetry
            _overwrite(frame, column)
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                frame.loc[0:50, column] = frame[column].iloc[-1]
            if digest(fastest(session(), driver).telemetry) != want:
                leaks.setdefault(driver, []).append(column)
    return {"channels that leak": leaks}


@scenario
def edit_before_load() -> dict[str, Any]:
    """``session.laps`` is edited first and ``load()`` comes after."""
    s = session(load=False)
    s.laps["LapStartTime"] = s.laps["LapStartTime"].dt.total_seconds() / 60
    s.load(weather=False, messages=False)
    lap = int(fastest(s, "VER")["LapNumber"])
    out = {}
    for name, number in (("lone lap", lap), ("second lap", lap - 3)):
        out[name] = str(tel(s, "VER", number)["SessionTime"].iloc[0])
    return out


@scenario
def clock() -> dict[str, Any]:
    """``session.laps`` is edited after ``load()``: the telemetry keeps its stored clock."""
    import pandas as pd

    def minutes(laps: Any) -> None:
        laps["LapStartTime"] = laps["LapStartTime"].dt.total_seconds() / 60

    def seconds(laps: Any) -> None:
        laps["LapStartTime"] = laps["LapStartTime"].dt.total_seconds()

    def shifted(laps: Any) -> None:
        laps["LapStartTime"] = laps["LapStartTime"] - laps["LapStartTime"].min()

    def dates(laps: Any) -> None:
        laps["LapStartDate"] = laps["LapStartDate"].dt.date

    def texts(laps: Any) -> None:
        laps["LapStartDate"] = laps["LapStartDate"].dt.strftime("%H:%M:%S")

    def zoned(laps: Any) -> None:
        laps["LapStartDate"] = (
            laps["LapStartDate"].dt.tz_localize("UTC").dt.tz_convert("Asia/Tokyo")
        )

    def rounded(laps: Any) -> None:
        laps["LapStartTime"] = laps["LapStartTime"].dt.round("s")

    def strings(laps: Any) -> None:
        laps["LapStartTime"] = laps["LapStartTime"].astype(str)

    def dropped(laps: Any) -> None:
        laps.pop("LapStartTime")

    def named(laps: Any) -> None:
        laps["Driver"] = laps["Driver"].astype(str)

    def numbers(laps: Any) -> None:
        laps["LapNumber"] = laps["LapNumber"].astype("int64")

    def in_place(laps: Any) -> None:
        laps.loc[:, "LapStartTime"] = pd.Timedelta(0)

    def renumbered(laps: Any) -> None:
        laps["LapNumber"] = laps["LapNumber"] + 1

    def swapped(laps: Any) -> None:
        names = {"VER": "NOR", "NOR": "VER"}
        laps["Driver"] = laps["Driver"].astype(str).map(lambda code: names.get(code, code))

    out: dict[str, Any] = {}
    for edit in (
        minutes, seconds, shifted, rounded, dates, texts, zoned, strings, dropped, named, numbers,
        in_place,
        renumbered,
        swapped,
    ):  # fmt: skip
        from tif1.cache import clear_lap_cache

        clear_lap_cache()
        s = session()
        number = int(fastest(s, "VER")["LapNumber"])
        edit(s.laps)
        READS.clear()
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            for name, lap in (("lone lap", number), ("second lap", number - 3)):

                def first_clock(lap: int = lap) -> list[str]:
                    frame = tel(s, "VER", lap)
                    return [str(frame[c].iloc[0]) for c in ("SessionTime", "Date") if c in frame]

                out[f"{edit.__name__}, {name}"] = attempt(first_clock)
        if caught:
            out[f"{edit.__name__}, warnings"] = sorted({str(w.message)[:60] for w in caught})
        out[f"_{edit.__name__} reads"] = reads()
    return out


@scenario
def threads() -> dict[str, Any]:
    """Eight threads read laps of one loaded session, with a very short switch interval."""
    from tif1.cache import clear_lap_cache

    base = session()
    drivers = codes(base)
    best = {d: int(fastest(base, d)["LapNumber"]) for d in drivers if fastest(base, d) is not None}
    laps = [int(n) for n in base.laps.pick_drivers("VER")["LapNumber"]]
    base._memo.single_lap_drivers.update(drivers)
    expected = {(d, n): digest(tel(base, d, n)) for d, n in best.items()}
    expected |= {("VER", n): digest(tel(base, "VER", n)) for n in laps}
    plans = {
        "same lap": [[("VER", best["VER"])]] * 8,
        "one driver": [[("VER", n) for n in laps[i + 1 :: 8]] for i in range(8)],
        "all drivers": [random.Random(i).sample(sorted(best.items()), len(best)) for i in range(8)],
    }
    sys.setswitchinterval(1e-6)
    out: dict[str, Any] = {}
    for name, plan in plans.items():
        wrong, errors, rounds = 0, Counter(), 0
        end = time.monotonic() + 12
        while time.monotonic() < end:
            rounds += 1
            clear_lap_cache()
            s = session()
            rows = {ref: lap_of(s, *ref) for refs in plan for ref in refs}
            barrier = threading.Barrier(8)

            def reader(
                refs: Any, rows: Any = rows, barrier: Any = barrier, errors: Any = errors
            ) -> None:
                nonlocal wrong
                barrier.wait()
                for ref in refs:
                    try:
                        if digest(rows[ref].telemetry) != expected[ref]:
                            wrong += 1
                    except Exception as e:
                        where = traceback.extract_tb(e.__traceback__)[-1]
                        errors[f"{type(e).__name__} {str(e)[:40]} {where.name}"] += 1

            workers = [threading.Thread(target=reader, args=(refs,)) for refs in plan]
            for worker in workers:
                worker.start()
            for worker in workers:
                worker.join()
        out[f"{name}, wrong"] = wrong
        out[f"_{name}, errors"] = dict(errors)
        out[f"{name}, any error"] = bool(errors)
        out[f"_{name}, rounds"] = rounds
    return out


def _in_children(jobs: list[Any], folder: Path) -> list[Any]:
    """Run each job in a forked child, all at the same time; a child has 40 s."""
    folder.mkdir(parents=True, exist_ok=True)
    pids = []
    for i, job in enumerate(jobs):
        pid = os.fork()
        if pid == 0:
            signal.alarm(40)
            try:
                (folder / f"{i}.json").write_text(json.dumps(attempt(job)), encoding="utf-8")
            finally:
                os._exit(0)
        pids.append(pid)
    results = []
    for i, pid in enumerate(pids):
        _, status = os.waitpid(pid, 0)
        path = folder / f"{i}.json"
        results.append(json.loads(path.read_text()) if path.exists() else f"died, status {status}")
    return results


@scenario
def fork() -> dict[str, Any]:
    """Forked children read laps of an inherited session, and of a pickled one."""
    out: dict[str, Any] = {}
    s = session()
    drivers = codes(s)[:16]

    def job(i: int, source: Any = None) -> Any:
        def run() -> Any:
            held = s if source is None else pickle.loads(source)
            if source is not None:
                held.load(weather=False, messages=False)
            answers = []
            for d in drivers[i::4]:
                lap = fastest(held, d)
                answers.append(digest(lap.telemetry))
                answers.append(digest(tel(held, d, int(lap["LapNumber"]) - 2)))
                answers.append(digest(held.laps.pick_drivers(d).telemetry))
            return answers

        return run

    out["inherited"] = _in_children([job(i) for i in range(4)], work("fork1"))
    try:
        data = pickle.dumps(s)
    except TypeError as e:
        out["_pickled"] = f"TypeError {e}"
    else:
        answers = _in_children([job(i, data) for i in range(4)], work("fork2"))
        out["_pickled equals inherited"] = answers == out["inherited"]
        both = [(lambda i=i: job(i)() == job(i, data)()) for i in range(4)]
        out["_inherited and pickled in one child"] = _in_children(both, work("fork3"))
    out["parent afterwards"] = [digest(fastest(s, d).telemetry) for d in drivers[:4]]
    fetch = fastest(s, drivers[4]).telemetry
    other = tel(s, drivers[7], 9)  # reads ahead may run now
    out["_parent"] = [len(fetch), len(other)]
    out["during reads ahead"] = _in_children([job(i) for i in range(4)], work("fork4"))
    return out


def _payload(folder: Path, driver: str, lap: int) -> dict[str, Any]:
    from tif1.cache import _decode_sqlite_value

    conn = sqlite3.connect(folder / "cache.sqlite")
    (data,) = conn.execute(
        "SELECT data FROM telemetry_cache WHERE driver = ? AND lap = ?", (driver, lap)
    ).fetchone()
    conn.close()
    return json.loads(_decode_sqlite_value(data))


@scenario
def damage() -> dict[str, Any]:
    """One tier of the cache is damaged, partial or gone."""
    from tif1.cache import get_cache

    out: dict[str, Any] = {}
    base = make_cache(work("damage"))
    number = int(fastest(session(load=False), "VER")["LapNumber"])
    get_cache().close()

    def store(folder: Path, change: Any) -> None:
        payload = _payload(folder, "VER", number)
        change(payload)
        sql(
            folder,
            "UPDATE telemetry_cache SET data = ? WHERE driver = 'VER' AND lap = ?",
            (json.dumps(payload), number),
        )

    def row(folder: Path, value: str, *params: Any) -> None:
        sql(folder, f"UPDATE {DRIVER_TABLE} SET {value} WHERE driver = 'VER'", params)

    cut = "frame = substr(frame, 1, length(frame) / 2)"
    cases = {
        "payload cut": lambda f: sql(
            f, "UPDATE telemetry_cache SET data = substr(data, 1, 5000) WHERE driver = 'VER'"
        ),
        "payload bytes": lambda f: sql(
            f, "UPDATE telemetry_cache SET data = ? WHERE driver = 'VER'", (b"\x00\x01" * 3000,)
        ),
        "payload text": lambda f: sql(
            f, "UPDATE telemetry_cache SET data = '[1, 2' WHERE driver = 'VER'"
        ),
        "payload gone": lambda f: sql(f, "DELETE FROM telemetry_cache"),
        "payload without speed": lambda f: store(f, lambda p: p.pop("speed")),
        "payload short speed": lambda f: store(f, lambda p: p.update(speed=p["speed"][:100])),
        "payload text in speed": lambda f: store(
            f, lambda p: p.update(speed=["x", *p["speed"][1:]])
        ),
        "payload without time": lambda f: store(f, lambda p: p.pop("time")),
        "row cut": lambda f: row(f, cut),
        "row bytes": lambda f: row(f, "frame = ?", b"\x00\x01" * 3000),
        "row gone": lambda f: sql(f, f"DELETE FROM {DRIVER_TABLE} WHERE driver = 'VER'"),
        "row with four laps": lambda f: row(f, "laps = ?", json.dumps([1, 2, number, 40])),
        "row and payload cut": lambda f: (
            row(f, cut),
            sql(f, "UPDATE telemetry_cache SET data = '[1' WHERE driver = 'VER'"),
        ),
        "read-only files": lambda f: (
            os.chmod(f / "cache.sqlite", 0o444),
            os.chmod(f, 0o555),
        ),
        "fine": lambda f: None,
    }
    from tif1 import cache as cache_module
    from tif1.config import get_config

    for name, change in cases.items():
        folder = work("damage-" + name.replace(" ", "-"))
        shutil.copytree(base, folder)
        change(folder)
        get_config()._config["cache_dir"] = str(folder)
        cache_module.clear_lap_cache()
        READS.clear()
        try:
            s = session()
            out[f"{name}: lone lap"] = attempt(lambda: tel(s, "VER", number))
            out[f"{name}: again"] = attempt(lambda: tel(s, "VER", number))
            out[f"{name}: second lap"] = attempt(lambda: tel(s, "VER", number - 3))
            out[f"{name}: all laps"] = attempt(lambda: s.laps.pick_drivers("VER").telemetry)
            out[f"{name}: other driver"] = attempt(lambda: fastest(s, "NOR").telemetry)
        except Exception as e:
            out[f"{name}: load"] = f"{type(e).__name__}: {str(e)[:80]}"
        out[f"_{name} reads"] = reads()
        get_cache().close()
        os.chmod(folder, 0o755)
        shutil.rmtree(folder)
    return out


@scenario
def gone_after_load() -> dict[str, Any]:
    """The cache is closed, emptied, replaced or made read-only between ``load()`` and the read."""
    from tif1 import cache as cache_module
    from tif1.cache import get_cache
    from tif1.config import get_config

    out: dict[str, Any] = {}
    base = make_cache(work("after"))
    empty = work("after-empty")
    empty.mkdir()

    def switch(folder: Path) -> None:
        get_cache().close()
        get_config()._config["cache_dir"] = str(folder)

    cases = {
        "closed": lambda: get_cache().close(),
        "cleared": lambda: get_cache().clear(),
        "invalidate telemetry": lambda: get_cache().invalidate("telemetry"),
        "invalidate memory": lambda: get_cache().invalidate("memory"),
        "read_only flag": lambda: setattr(get_cache(), "read_only", True),
        "fresh folder": lambda: switch(empty),
        "session cache off": None,
    }
    for name, change in cases.items():
        folder = work("after-" + name.replace(" ", "-"))
        shutil.copytree(base, folder)
        get_config()._config["cache_dir"] = str(folder)
        cache_module.clear_lap_cache()
        s = session()
        number = int(fastest(s, "VER")["LapNumber"])
        if change is None:
            s.enable_cache = False
        else:
            change()
        READS.clear()
        out[f"{name}: lone lap"] = attempt(lambda: tel(s, "VER", number))
        out[f"{name}: second lap"] = attempt(lambda: tel(s, "VER", number - 3))
        out[f"{name}: all laps"] = attempt(lambda: s.laps.pick_drivers("NOR").telemetry)
        out[f"_{name} reads"] = reads()
        get_cache().close()
        shutil.rmtree(folder)
    return out


@scenario
def orders() -> dict[str, Any]:
    """Loads and reads in every order give the same frames."""
    out: dict[str, Any] = {}

    def lone(s: Any) -> list[str]:
        return [digest(fastest(s, d).telemetry) for d in ("VER", "NOR", "HAM")]

    def second(s: Any) -> list[str]:
        return [digest(tel(s, d, 9)) for d in ("VER", "NOR", "HAM")]

    def merged(s: Any) -> list[str]:
        return [digest(s.laps.pick_drivers(d).telemetry) for d in ("VER", "NOR", "HAM")]

    def every(s: Any) -> str:
        frames = s.fetch_all_laps_telemetry()
        h = hashlib.blake2b(digest_size=8)
        for ref in sorted(frames):
            h.update(f"{ref}{digest(frames[ref])}".encode())
        return f"{len(frames)}:{h.hexdigest()}"

    def car(s: Any) -> list[str]:
        return [digest(s.car_data[d]) for d in ("VER", "NOR", "HAM")]

    def numbers(s: Any) -> list[str]:
        return [digest(s.laps.pick_drivers(n).pick_fastest().get_telemetry()) for n in ("1", "4")]

    def quick(s: Any) -> str:
        laps = s.laps.pick_quicklaps()
        return hashlib.blake2b(
            "".join(digest(lap.telemetry) for _, lap in laps.iloc[::9].iterlaps()).encode(),
            digest_size=8,
        ).hexdigest()

    def tels(s: Any) -> str:
        return digest(s.get_fastest_laps_tels(by_driver=True))

    def one(s: Any) -> str:
        return digest(s.get_fastest_lap_tel())

    def drivers(s: Any) -> list[str]:
        return [digest(s.get_driver(d).get_lap(12).telemetry) for d in ("VER", "HAM")]

    def load(s: Any) -> str:
        s.load(weather=False, messages=False)
        return ""

    def eager(s: Any) -> str:
        s.load(weather=False, messages=False, telemetry="eager")
        return ""

    def laps_only(s: Any) -> str:
        s.load(weather=False, messages=False, telemetry=False)
        return ""

    plans = [
        (lone, load, lone, second, merged),
        (load, lone, load, second, lone),
        (load, lone, merged, second, every),
        (load, merged, lone, second),
        (load, lone, every, lone, merged),
        (load, lone, car, second),
        (load, lone, eager, second, merged),
        (eager, lone, second, every),
        (laps_only, lone, load, second, merged),
        (load, quick, lone, merged),
        (load, lone, quick, second),
        (load, tels, lone, second, one),
        (load, one, lone, second, tels),
        (load, numbers, lone, drivers, merged),
        (load, second, lone, merged, every),
        (drivers, load, drivers, lone, second),
    ]
    for plan in plans:
        name = " > ".join(step.__name__ for step in plan)
        READS.clear()
        s = session(load=False)
        out[name] = [attempt(lambda step=step: step(s)) for step in plan]
        out[f"_{name}"] = reads()
    return out


def _overwrite(frame: Any, column: str) -> int:
    """Write into every array a script can get of a column; returns how many writes worked."""
    done = 0
    for get in (
        lambda: frame[column].to_numpy(),
        lambda: frame[column].values,
        lambda: frame[column].array,
    ):
        try:
            values = get()
            half = len(values) // 2
            if len(values) > 1:
                values[:half] = values[half : 2 * half]
                values[0:1] = values[-1:]
                done += 1
        except (TypeError, ValueError, NotImplementedError):
            continue
    return done


@scenario
def edits() -> dict[str, Any]:
    """Edits of a returned frame, column by column, and what else changes."""
    from tif1.cache import clear_lap_cache

    out: dict[str, Any] = {}
    # laps selections -> session.laps, and session.laps -> an earlier selection
    selections = {
        "pick_drivers": lambda laps: laps.pick_drivers("VER"),
        "pick_drivers two": lambda laps: laps.pick_drivers(["VER", "NOR"]),
        "pick_driver number": lambda laps: laps.pick_driver("1"),
        "pick_team": lambda laps: laps.pick_team("McLaren"),
        "pick_driver": lambda laps: laps.pick_driver("VER"),
    }
    for name, pick in selections.items():
        clear_lap_cache()
        s = session()
        whole = digest(s.laps)
        picked = pick(s.laps)
        columns = list(picked.columns)
        leaks = []
        for column in columns:
            _overwrite(picked, column)
            if digest(s.laps) != whole:
                leaks.append(column)
                whole = digest(s.laps)
        out[f"{name} -> session.laps"] = leaks
        clear_lap_cache()
        s = session()
        picked = pick(s.laps)
        before = digest(picked)
        for column in columns:
            _overwrite(s.laps, column)
        out[f"session.laps -> {name}"] = digest(picked) == before
    clear_lap_cache()
    # telemetry
    clean = session()
    clean._memo.single_lap_drivers.update(codes(clean))
    number = int(fastest(clean, "VER")["LapNumber"])
    want = {
        "same lap": digest(tel(clean, "VER", number)),
        "next lap": digest(tel(clean, "VER", number + 1)),
        "all laps": digest(clean.laps.pick_drivers("VER").telemetry),
    }
    out["clean"] = want

    def after(s: Any) -> dict[str, bool]:
        return {
            "same lap": digest(tel(s, "VER", number)) == want["same lap"],
            "next lap": digest(tel(s, "VER", number + 1)) == want["next lap"],
            "all laps": digest(s.laps.pick_drivers("VER").telemetry) == want["all laps"],
        }

    sources = {
        "lap": lambda s: tel(s, "VER", number),
        "lap.get_telemetry()": lambda s: lap_of(s, "VER", number).get_telemetry(),
        "all laps": lambda s: s.laps.pick_drivers("VER").telemetry,
        "car_data": lambda s: s.car_data["VER"],
    }
    for name, read in sources.items():
        s = session()
        frame = read(s)
        for column in list(frame.columns):
            _overwrite(frame, column)
        out[f"{name} edited, this session"] = after(s)
        out[f"{name} edited, a new session"] = after(session())
    return out


@scenario
def copies() -> dict[str, Any]:
    """Pickled and deep-copied sessions beside the original (the control cannot pickle)."""
    out: dict[str, Any] = {}

    def answers(s: Any) -> list[str]:
        result = []
        for d in ("VER", "NOR", "HAM"):
            lap = fastest(s, d)
            result.append(digest(lap.telemetry))
            result.append(digest(tel(s, d, 9)))
            result.append(digest(s.laps.pick_drivers(d).telemetry))
        return result

    fresh = session()
    want = answers(fresh)
    out["original"] = want
    states = {
        "loaded": lambda: session(),
        "not loaded": lambda: session(load=False),
        "after lone laps": lambda: (s := session(), [fastest(s, d).telemetry for d in FEW])[0],
        "after answers": lambda: fresh,
    }
    ways = {
        "pickle": lambda s: pickle.loads(pickle.dumps(s)),
        "deepcopy": copy.deepcopy,
        "copy": copy.copy,
    }
    for state, make in states.items():
        for way, duplicate in ways.items():
            for reload in (False, True):

                def run(make: Any = make, duplicate: Any = duplicate, reload: Any = reload) -> Any:
                    original = make()
                    twin = duplicate(original)
                    if reload:
                        twin.load(weather=False, messages=False)
                    good = answers(twin) == want
                    return [good, answers(original) == want, twin.laps.session is twin]

                out[f"_{state}, {way}, load again {reload}"] = attempt(run)
    # a selection and a lap carry the session; edits of the copy stay there
    s = session()

    def lap_copy() -> Any:
        lap = pickle.loads(pickle.dumps(fastest(s, "VER")))
        frame = lap.telemetry
        _edit_gears(frame)
        return digest(fastest(session(), "VER").telemetry) == want[0]

    out["_edit of a pickled lap's telemetry, new session clean"] = attempt(lap_copy)

    def deep() -> Any:
        twin = copy.deepcopy(s)
        _edit_gears(fastest(twin, "VER").telemetry)
        return [
            digest(fastest(s, "VER").telemetry) == want[0],
            digest(fastest(session(), "VER").telemetry) == want[0],
        ]

    out["_edit of a deep copy's telemetry, original and new session clean"] = attempt(deep)
    return out


@scenario
def cold() -> dict[str, Any]:
    """An empty folder is filled by a cold loop (files from memory), then a second session loads."""
    import meteorjson as orjson

    from tif1 import async_fetch, core, first_wave, payload_loader
    from tif1.cache import _decode_sqlite_value, clear_lap_cache, get_cache
    from tif1.config import get_config
    from tif1.exceptions import DataNotFoundError

    config = get_config()._config
    folder = work("cold")
    folder.mkdir(parents=True)
    config.update(cache_dir=str(folder), offline_mode=False, ergast_results=False)
    config.update(cdn_preconnect=False, session_lookahead=False)
    warm = sqlite3.connect(
        f"file:{os.environ['CB1_WARM']}/cache.sqlite?mode=ro", uri=True, check_same_thread=False
    )
    lock = threading.Lock()
    asked: Counter[str] = Counter()

    def body(path: str) -> bytes | None:
        with lock:
            asked[path] += 1
            if path.endswith("_tel.json"):
                driver, name = path.split("/")
                found = warm.execute(
                    "SELECT data FROM telemetry_cache WHERE session='Race' AND driver=? AND lap=?",
                    (driver, int(name.split("_")[0])),
                ).fetchone()
                return None if not found else b'{"tel":' + _bytes(found[0]) + b"}"
            found = warm.execute(
                "SELECT data FROM cache WHERE key=?", (f"2025/{GP}/Race/{path}",)
            ).fetchone()
            return None if not found else _bytes(found[0])

    def _bytes(stored: Any) -> bytes:
        value = _decode_sqlite_value(stored)
        return value if isinstance(value, bytes) else value.encode()

    class Client:
        def get_with_status(self, url: str, timeout: float) -> Any:  # noqa: ARG002
            time.sleep(0.003)
            found = body(url.split("/Race/", 1)[1]) if "/Race/" in url else None
            return (404, None) if found is None else (200, found)

        def get(self, url: str, timeout: float) -> Any:
            return self.get_with_status(url, timeout)[1]

        def close(self) -> None:
            pass

    def refused(_self: Any, url: str, **_kwargs: Any) -> Any:
        raise DataNotFoundError(url=url)

    async def fetch(requests: Any, **options: Any) -> Any:
        results = []
        for year, gp, name, path in requests:
            found = body(path)
            value = None if found is None else orjson.loads(found)
            writes = options.get("telemetry_writes")
            if value is not None and path.endswith("_tel.json"):
                driver, file = path.split("/")
                entry = (year, gp, name, driver, int(file.split("_")[0]), value["tel"])
                if writes is not None:
                    writes.append(entry)
                elif options.get("write_cache"):
                    get_cache().set_telemetry(*entry)
            elif value is not None and options.get("write_cache"):
                get_cache().set(f"{year}/{gp}/{name}/{path}", value)
            results.append(value)
        return results

    first_wave.reset()
    first_wave._client = Client()  # type: ignore[assignment]
    payload_loader.NiquestsTransport.get_json_niquests = refused  # type: ignore[method-assign]
    core.fetch_multiple_async = fetch
    async_fetch.fetch_multiple_async = fetch

    def make() -> Any:
        clear_lap_cache()
        s = core.Session(2025, "Bahrain Grand Prix", "Race", enable_cache=True, lib="pandas")
        s.load(weather=False, messages=False)
        return s

    out: dict[str, Any] = {}
    s = make()
    drivers = codes(s)
    out["cold loop"] = [digest(fastest(s, d).get_car_data()) for d in drivers[:8]]
    out["cold wave"] = digest(s.laps.pick_drivers(drivers[1]).telemetry)
    out["cold second lap"] = digest(tel(s, drivers[2], 10))
    get_cache().flush()
    twice = [path for path, count in asked.items() if count > 1 and path.endswith("_tel.json")]
    out["_files asked twice"] = twice
    asked.clear()
    READS.clear()
    s = make()
    out["then warm: loop"] = [digest(fastest(s, d).get_car_data()) for d in drivers[:8]]
    out["_reads"] = reads()
    out["then warm: second laps"] = [digest(tel(s, d, 10)) for d in drivers[:4]]
    out["then warm: all laps"] = digest(s.laps.pick_drivers(drivers[1]).telemetry)
    out["_files asked by the second session"] = len(asked)

    def twin() -> Any:
        other = pickle.loads(pickle.dumps(s))
        return digest(fastest(other, drivers[0]).get_car_data()) == out["cold loop"][0]

    out["_pickled"] = attempt(twin)
    for thread in threading.enumerate():
        if thread.name == "tif1-lookahead":
            thread.join(5)
    return out


@scenario
def cache_off() -> dict[str, Any]:
    """Sessions with the cache off, offline: the same errors or frames."""
    import tif1

    def off() -> Any:
        s = tif1.get_session(2025, "Bahrain Grand Prix", "Race", lib="pandas", enable_cache=False)
        s.load(weather=False, messages=False)
        return fastest(s, "VER").telemetry

    out = {"cache off": attempt(off)}
    s = session()

    def turned_off() -> Any:
        s.enable_cache = False
        return [digest(fastest(s, d).telemetry) for d in FEW] + [digest(tel(s, "VER", 9))]

    out["turned off after load"] = attempt(turned_off)
    return out


# -- driver --------------------------------------------------------------------


def child(name: str) -> None:
    logging.disable(logging.CRITICAL)
    count_reads()
    started = time.monotonic()
    try:
        result = SCENARIOS[name]()
    except Exception:
        result = {"SCENARIO FAILED": traceback.format_exc()[-1500:]}
    result["_seconds"] = round(time.monotonic() - started, 1)
    Path(os.environ["CB1_RESULT"]).write_text(json.dumps(result), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenarios", nargs="*")
    parser.add_argument("--control", default=f"{os.environ.get('R', '')}/control/src")
    parser.add_argument("--candidate", default=f"{os.environ.get('C', '')}/src")
    parser.add_argument("--work", default=f"{os.environ.get('C', '')}/out/cb1")
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--child", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.child:
        child(args.child)
        return
    area = Path(args.work)
    shutil.rmtree(area, ignore_errors=True)
    area.mkdir(parents=True)
    differ = 0
    for name in args.scenarios or list(SCENARIOS):
        jobs = {}
        for arm, src in (("control", args.control), ("candidate", args.candidate)):
            env = dict(os.environ, PYTHONPATH=src, CB1_WARM=os.environ["TIF1_CACHE_DIR"])
            env |= {"CB1_WORK": str(area / arm / name), "CB1_RESULT": str(area / f"{arm}.json")}
            env["TIF1_OFFLINE_MODE"] = "true"
            command = [sys.executable, __file__, "--child", name]
            jobs[arm] = subprocess.Popen(command, env=env)
        for job in jobs.values():
            job.wait(150)
        answers = {}
        for arm in jobs:
            path = area / f"{arm}.json"
            answers[arm] = json.loads(path.read_text()) if path.exists() else {"DIED": True}
            path.unlink(missing_ok=True)
        old, new = answers["control"], answers["candidate"]
        keys = list(dict.fromkeys([*new, *old]))
        different = [k for k in keys if not k.startswith("_") and old.get(k) != new.get(k)]
        compared = sum(not k.startswith("_") for k in keys)
        differ += len(different)
        print(f"== {name}: {compared} answers, {len(different)} differ")
        for k in keys:
            if k in different:
                print(f"  DIFF {k}\n     control   {old.get(k)}\n     candidate {new.get(k)}")
            elif args.verbose and k.startswith("_"):
                print(f"  {k[1:]}\n     control   {old.get(k)}\n     candidate {new.get(k)}")
            elif args.verbose:
                print(f"  same {k}: {str(new.get(k))[:200]}")
        sys.stdout.flush()
    shutil.rmtree(area, ignore_errors=True)
    print("answers that differ:", differ)


if __name__ == "__main__":
    main()
