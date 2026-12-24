"""Where the warm polars script `[s.car_data[d] for d in s.drivers]` spends its time (Nemea FL2).

Every run is a fresh offline process on the cache in TIF1_CACHE_DIR, medians in ms:

- `split`: the script with timers around the steps of the call. A step's time excludes the steps
  inside it. `gc` is inside the other steps. `wait` is wall minus the CPU time of the calling thread.
- `plain`: the same script without timers.
- `floor1` / `floor4`: get_session, then the 20 stored rows read and decoded and nothing else, on the
  calling thread / on four threads with tif1's own reader connections.
- `raw`: the same rows stored without compression, decoded on one thread (what is left of the
  decode without LZ4). Uses pyarrow to rewrite them, so only its own numbers count.

Usage: PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
    python tools/perf/nemea_fl2_split.py [--rounds 6] [--arms split,plain,floor1,floor4,raw] [--one-cpu]

`--one-cpu` pins the processes to one CPU. Pitfall: the timers cost about 0.3 us a call, and the wrapped
names must exist in the tree (a missing one is skipped and its time falls to its caller).
"""

import argparse
import gc
import json
import os
import resource
import statistics
import subprocess
import sys
import time
from pathlib import Path

clock = time.perf_counter

STEPS = {
    "tif1.cache": (
        "_read_polars_ipc_row",
        "_polars_ipc_stream_frame",
        "_cut_polars_laps",
        "Cache._get_polars_ipc_frames",
        "Cache.get_polars_rows",
    ),
    "tif1.core": (
        "Session._memoized_telemetry",
        "Session._telemetry_frames_for_refs",
        "Session._polars_driver_row",
    ),
    "tif1.models_polars": (
        "PolarsLaps.pick_driver",
        "PolarsLaps._telemetry_refs",
        "PolarsLaps._lap_telemetry_frames",
        "PolarsLaps._concat_telemetry",
        "PolarsTelemetry._session_time_as_time",
        "_stack_rows",
        "_join_stored_laps",
        "_first_lap_start_ns",
        "_join_one_driver_laps",
        "_rebase_lap_time",
        "_filter_rows",
    ),
    "tif1.models_shared": ("LazyTelemetryDict._driver_entry",),
}


def _wrap(times: dict[str, float]) -> None:
    import importlib

    stack: list[float] = []

    def timed(name, fn):
        def call(*args, **kwargs):
            stack.append(0.0)
            t = clock()
            try:
                return fn(*args, **kwargs)
            finally:
                spent = clock() - t
                times[name] = times.get(name, 0.0) + (spent - stack.pop()) * 1000
                if stack:
                    stack[-1] += spent

        return call

    for module_name, names in STEPS.items():
        module = importlib.import_module(module_name)
        for name in names:
            owner = module
            *parents, attr = name.split(".")
            for parent in parents:
                owner = getattr(owner, parent, None)
            fn = getattr(owner, attr, None)
            if fn is not None:
                setattr(owner, attr, timed(attr, fn))


def child(arm: str) -> None:
    out: dict[str, float] = {}
    t0 = clock()
    import tif1

    s = tif1.get_session(2025, 4, "R", lib="polars")
    out["get_session"] = (clock() - t0) * 1000
    if arm in ("split", "plain"):
        spent = {"gc": 0.0}
        if arm == "split":
            _wrap(out)
            began = [0.0]

            def on_gc(phase, _info):
                if phase == "start":
                    began[0] = clock()
                else:
                    spent["gc"] += (clock() - began[0]) * 1000

            gc.callbacks.append(on_gc)
        faults = resource.getrusage(resource.RUSAGE_SELF).ru_minflt
        t, cpu = clock(), time.thread_time()
        drivers = s.drivers
        out["s.drivers"] = (clock() - t) * 1000
        t1 = clock()
        _ = s.laps
        out["s.laps"] = (clock() - t1) * 1000
        t1 = clock()
        frames = [s.car_data[d] for d in drivers]
        out["loop"] = (clock() - t1) * 1000
        out["total"] = (clock() - t) * 1000
        out["wait"] = out["total"] - (time.thread_time() - cpu) * 1000
        out["faults"] = resource.getrusage(resource.RUSAGE_SELF).ru_minflt - faults
        if arm == "split":
            out["gc"] = spent["gc"]
        out["chunks VER"] = frames[0].n_chunks()
        out["rows"] = sum(f.height for f in frames)
        out["numpy"] = float("numpy" in sys.modules)
        out["polars pool"] = float(len(list(Path("/proc/self/task").iterdir())))
    else:
        from tif1 import cache as c

        cache = c.get_cache()
        key = (s.year, s.gp, s.session)
        where = f"FROM {c._POLARS_IPC_TABLE} WHERE year = ? AND gp = ? AND session = ?"
        t = clock()
        rows = cache.conn.execute(f"SELECT driver, rowid, length(frame) {where}", key).fetchall()
        if arm == "floor4":
            from concurrent.futures import ThreadPoolExecutor

            with ThreadPoolExecutor(4) as pool:
                frames = list(pool.map(lambda row: c._read_polars_tier_row(cache, key, row), rows))
            assert all(row[4] is None for row in frames)
        else:
            sql = decode = 0.0
            blobs = []
            frames = []
            for driver, _rowid, _n in rows:
                t1 = clock()
                blob = cache.conn.execute(
                    f"SELECT frame {where} AND driver = ?", (*key, driver)
                ).fetchone()[0]
                sql += clock() - t1
                if arm == "raw":
                    blobs.append(blob)
                    continue
                t1 = clock()
                frames.append(c._read_polars_ipc_row(blob))
                decode += clock() - t1
            out["sqlite"], out["decode"] = sql * 1000, decode * 1000
        out["floor"] = (clock() - t) * 1000
        if arm == "raw":
            import pyarrow as pa
            from pyarrow import ipc

            plain = []
            for blob in blobs:
                table = ipc.open_file(pa.BufferReader(blob)).read_all()
                sink = pa.BufferOutputStream()
                with ipc.new_stream(sink, table.schema) as writer:
                    writer.write_table(table)
                plain.append(sink.getvalue().to_pybytes())
                del table
            t1 = clock()
            frames = [c._polars_ipc_stream_frame(body) for body in plain]
            out["decode, no LZ4"] = (clock() - t1) * 1000
            out["stored MB"] = sum(map(len, blobs)) / 1e6
            out["plain MB"] = sum(map(len, plain)) / 1e6
    out["peak MB"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    print("@@" + json.dumps(out))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--arms", default="split,plain,floor1,floor4,raw")
    parser.add_argument("--one-cpu", action="store_true")
    parser.add_argument("--child")
    args = parser.parse_args()
    if args.child:
        child(args.child)
        return
    if args.one_cpu:
        os.sched_setaffinity(0, {0})
    arms = args.arms.split(",")
    runs: dict[str, list[dict[str, float]]] = {arm: [] for arm in arms}
    for i in range(args.rounds):
        for arm in arms if i % 2 else reversed(arms):
            t = clock()
            proc = subprocess.run(
                [sys.executable, __file__, "--child", arm],
                capture_output=True,
                text=True,
                check=False,
            )
            wall = (clock() - t) * 1000
            lines = [x for x in proc.stdout.splitlines() if x.startswith("@@")]
            if not lines:
                raise SystemExit(f"{arm}: {proc.stderr[-1500:]}")
            runs[arm].append({"wall": wall, **json.loads(lines[0][2:])})
    for arm, records in runs.items():
        print(f"== {arm}{' (one CPU)' if args.one_cpu else ''}")
        for key in records[0]:
            values = [record[key] for record in records]
            print(f"  {key:28} {statistics.median(values):9.1f}  min {min(values):9.1f}")


if __name__ == "__main__":
    main()
