"""FL1: the warm pandas loop ``[s.car_data[d] for d in s.drivers]`` against its floor.

Every run is a fresh offline process on the cache in TIF1_CACHE_DIR; the order of the arms alternates.
The timer starts after ``get_session``.

    python tools/perf/nemea_fl1_split.py --split [--cpus 1] [--src TREE/src]
        self time, system time and page faults of every part of the loop
    python tools/perf/nemea_fl1_split.py --arms control=A/src,candidate=B/src [--work all,ver]
        interleaved A/B: phase, wall, peak memory, pairs won against the first arm

An arm named ``floor*`` runs the floor over the tree given: ``floor_sql`` (SELECT, one thread),
``floor_blob`` (blobopen, one thread), ``floor_pool`` (blobopen on four connections). A floor reads and
decompresses the 20 rows and keeps the buffers; it does not widen them or build a frame.
Workloads: all, ver, fastest, fetch_all, tel3 (one driver's telemetry three times), three, again.
Pitfall: the timers of --split add about 1 us per call; compare arms only without them.
"""

import argparse
import functools
import gc
import json
import os
import resource
import statistics
import subprocess
import sys
import time
from pathlib import Path


class Timers:
    """Self time, system time and minor faults per name (a stack: children are taken off)."""

    def __init__(self) -> None:
        self.stack: list[str] = []
        self.sums: dict[str, list[float]] = {}
        self.last = self.now()

    def now(self):
        usage = resource.getrusage(resource.RUSAGE_THREAD)
        return time.perf_counter(), usage.ru_stime, usage.ru_minflt

    def tick(self) -> None:
        now = self.now()
        if self.stack:
            row = self.sums.setdefault(self.stack[-1], [0.0, 0.0, 0.0, 0.0])
            for i in range(3):
                row[i] += now[i] - self.last[i]
        self.last = now

    def push(self, name: str) -> None:
        self.tick()
        self.stack.append(name)
        self.sums.setdefault(name, [0.0, 0.0, 0.0, 0.0])[3] += 1

    def pop(self) -> None:
        self.tick()
        self.stack.pop()

    def wrap(self, owner, attr: str, name: str) -> None:
        fn = owner.__dict__.get(attr) if isinstance(owner, type) else getattr(owner, attr, None)
        if fn is None:
            return
        static = isinstance(fn, staticmethod)
        inner = fn.__func__ if static else fn

        @functools.wraps(inner)
        def timed(*args, **kwargs):
            self.push(name)
            try:
                return inner(*args, **kwargs)
            finally:
                self.pop()

        setattr(owner, attr, staticmethod(timed) if static else timed)

    def gc_event(self, phase: str, _info) -> None:
        if phase == "start":
            self.push("garbage collection")
        else:
            self.pop()


def install(timers: Timers) -> None:
    from tif1 import cache, models, models_shared
    from tif1.core import Session
    from tif1.core_utils import frame_codec, frame_narrow

    source = frame_codec.DriverFrameSource
    for owner, attr, name in (
        (models_shared.LazyTelemetryDict, "__getitem__", "dictionary, driver lookup"),
        (models.Laps, "pick_driver", "pick_driver"),
        (models.Laps, "_telemetry_merged", "lap list (refs)"),
        (cache.Cache, "get_driver_merged_frame", "SQLite read"),
        (cache, "_decompress_row", "lz4"),
        (cache, "_expand_narrow_row", "lz4"),
        (frame_narrow, "expand", "widen"),
        (source, "__init__", "decode: arrays, object columns"),
        (frame_codec, "_decode_str", "decode: str column"),
        (frame_codec, "_direct_blocks_ok", "one-time pandas check"),
        (source, "merged", "merge: which rows"),
        (source, "_piece_frame", "merge: gather"),
        (source, "_joined_pieces", "merge: two layouts"),
        (frame_codec, "_str_spans", "merge: str column"),
        (frame_codec, "_frame_from_blocks", "DataFrame object"),
        (models, "_with_session_clock", "session clock check"),
        (models, "_first_lap_start_ns", "lap join"),
        (models, "_join_lap_telemetry", "lap join"),
        (models.Telemetry, "_session_time_as_time", "Time = SessionTime"),
        (Session, "_ensure_lazy_telemetry", "lap list (refs)"),
    ):
        timers.wrap(owner, attr, name)
    gc.callbacks.append(timers.gc_event)


def floor(session, how: str) -> list:
    from tif1 import cache

    codec = cache._pa_lz4_codec()
    store = cache.get_cache()
    conn = store.conn
    key = (session.year, session.gp, session.session)
    table = cache._PANDAS_DRIVER_TABLE
    where = "WHERE year = ? AND gp = ? AND session = ?"
    plan = __import__("tif1.core_utils.frame_narrow", fromlist=["split_row"]).split_row

    def unpack(blob):
        inner = plan(blob)[1]
        size = int.from_bytes(inner[6:14], "little")
        return codec.decompress(inner, decompressed_size=size, memory_pool=cache._PA_LZ4_POOL[0])

    if how == "floor_sql":
        names = [r[0] for r in conn.execute(f"SELECT driver FROM {table} {where}", key)]
        sql = f"SELECT frame FROM {table} {where} AND driver = ?"
        return [unpack(conn.execute(sql, (*key, name)).fetchone()[0]) for name in names]
    rowids = [r[0] for r in conn.execute(f"SELECT rowid FROM {table} {where}", key)]

    def one(connection, rowid):
        with connection.blobopen(table, "frame", rowid, readonly=True) as handle:
            blob = handle.read()
        return unpack(blob)

    if how == "floor_blob":
        return [one(conn, rowid) for rowid in rowids]
    from concurrent.futures import ThreadPoolExecutor

    def pooled(rowid):
        reader = store._open_reader()
        try:
            return one(reader, rowid)
        finally:
            store._release_reader(reader)

    with ThreadPoolExecutor(4) as pool:
        return list(pool.map(pooled, rowids))


def child(work: str, split: bool, how: str) -> None:
    import tif1

    s = tif1.get_session(2025, 4, "R", lib="pandas")
    timers = Timers()
    if split:
        s.laps  # noqa: B018 - the first read of the laps table is a line of its own below
        install(timers)
        timers.push("rest of the loop")
    before = resource.getrusage(resource.RUSAGE_SELF)
    start = time.perf_counter()
    if how:
        keep = floor(s, how)
    elif work == "all":
        keep = [s.car_data[d] for d in s.drivers]
    elif work == "ver":
        keep = [s.car_data["VER"]]
    elif work == "three":
        keep = [s.car_data[d] for d in s.drivers[:3]]
    elif work == "again":
        keep = [s.laps.pick_drivers(d).telemetry for d in s.drivers]
    elif work == "fastest":
        keep = [s.laps.pick_drivers(d).pick_fastest().get_car_data() for d in s.drivers]
    elif work == "fetch_all":
        keep = [s.fetch_all_laps_telemetry()]
    elif work == "tel3":
        keep = [s.laps.pick_drivers("VER").telemetry for _ in range(3)]
    else:
        raise SystemExit(work)
    phase = (time.perf_counter() - start) * 1000
    after = resource.getrusage(resource.RUSAGE_SELF)
    record = {
        "phase": phase,
        "sys": (after.ru_stime - before.ru_stime) * 1000,
        "faults": after.ru_minflt - before.ru_minflt,
        "peak": after.ru_maxrss / 1024,
        "n": len(keep),
    }
    if split:
        timers.pop()
        gc.callbacks.clear()
        record["parts"] = timers.sums
    print("@@" + json.dumps(record))


def run(src: str, work: str, how: str = "", *, split: bool = False, cpus: str = "") -> dict:
    env = dict(os.environ, PYTHONPATH=str(Path(src).resolve()), TIF1_OFFLINE_MODE="true")
    pin = ["taskset", "-c", cpus] if cpus else []
    command = [*pin, sys.executable, __file__, "--child", work, "1" if split else "", how]
    start = time.perf_counter()
    done = subprocess.run(command, capture_output=True, text=True, env=env, check=False)
    wall = (time.perf_counter() - start) * 1000
    line = next((x[2:] for x in done.stdout.splitlines() if x.startswith("@@")), None)
    if line is None:
        raise SystemExit(done.stderr[-2000:])
    return {**json.loads(line), "wall": wall}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--child", nargs=3)
    parser.add_argument("--split", action="store_true")
    parser.add_argument("--src", default="src")
    parser.add_argument("--cpus", default="", help="taskset list, for example 1")
    parser.add_argument("--arms", default="")
    parser.add_argument("--work", default="all")
    parser.add_argument("--pairs", type=int, default=8)
    parser.add_argument("--out")
    args = parser.parse_args()
    if args.child:
        child(args.child[0], bool(args.child[1]), args.child[2])
        return
    if args.split:
        runs = [run(args.src, args.work, split=True, cpus=args.cpus) for _ in range(args.pairs + 1)]
        runs = runs[1:]
        names = sorted({n for r in runs for n in r["parts"]})
        rows = []
        for name in names:
            cells = [r["parts"].get(name, [0, 0, 0, 0]) for r in runs]
            rows.append([statistics.median(c[i] for c in cells) for i in range(4)] + [name])
        for wall, stime, faults, calls, name in sorted(rows, reverse=True):
            line = f"{wall * 1000:8.2f} ms  sys {stime * 1000:6.1f}  faults {faults:7.0f}"
            print(f"{line}  x{calls:<5.0f} {name}")
        print(f"{statistics.median(r['phase'] for r in runs):8.2f} ms  measured, with timers")
        return
    arms = dict(a.split("=", 1) for a in args.arms.split(","))
    out: dict = {}
    for work in args.work.split(","):
        runs_of: dict[str, list[dict]] = {name: [] for name in arms}
        for i in range(args.pairs + 1):
            for name in arms if i % 2 else reversed(arms):
                how = name if name.startswith("floor") else ""
                record = run(arms[name], work, how, cpus=args.cpus)
                if i:
                    runs_of[name].append(record)
        first = next(iter(arms))
        for name, runs in runs_of.items():
            cells = []
            for key in ("phase", "wall", "sys", "faults", "peak"):
                values = [r[key] for r in runs]
                won = sum(a[key] > v for a, v in zip(runs_of[first], values, strict=True))
                cells.append(f"{key} {statistics.median(values):7.1f} ({won}/{len(values)})")
            print(f"{work:9} {name:12} " + "  ".join(cells), flush=True)
        out[work] = runs_of
    if args.out:
        Path(args.out).write_text(json.dumps(out), encoding="utf-8")


if __name__ == "__main__":
    main()
