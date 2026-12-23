"""Warm sync calls, async twins and sync calls inside a running loop, side by side (Mycenae M18).

    python tools/perf/mycenae_m18_async.py [--lib polars] [--runs 5] [--online]
        [--arms name=SRC,name=SRC] [--scripts load,laps,...] [--out FILE]

Each script runs in a fresh process on the cache in TIF1_CACHE_DIR, three ways:

- ``sync``: the plain call, no event loop;
- ``loop``: the same sync call inside a running event loop (a Jupyter cell);
- ``async``: the ``*_async`` twin in the same loop.

``loop`` and ``async`` both pay the asyncio import, so their difference is what
the twin costs. ``--online`` turns offline mode off (the default of a user's
process) and makes every outgoing connection fail: a fully cached session must
not need one; attempts are printed as ``net``. Use a private copy of the cache
with ``--online``. Arms are interleaved. Run it through tools/perf/heavy.py.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import time

SCRIPTS = {
    "load": ("load()", "await load_async()"),
    "laps": ("laps", "await laps_async()"),
    "fastest": ("get_fastest_laps()", "await get_fastest_laps_async()"),
    "fastest_tel": ("get_fastest_lap_tel()", "await get_fastest_lap_tel_async()"),
    "fastest_tels": ("get_fastest_laps_tels()", "await get_fastest_laps_tels_async()"),
    "all_tel": ("fetch_all_laps_telemetry()", "await fetch_all_laps_telemetry_async()"),
    # load() after ``import tif1.jupyter``: "kernel" as in a notebook kernel, where
    # ``import tif1`` starts its pandas preload thread; "cards" without that thread
    # (TIF1_PRELOAD_IMPORTS=0)
    "kernel": ("load()", "await load_async()"),
    "cards": ("load()", "await load_async()"),
}


def child(script: str, mode: str, lib: str) -> None:
    t0 = time.perf_counter()
    import socket

    attempts = []

    def refuse(self, address):
        attempts.append(address)
        raise OSError("network blocked by the probe")

    socket.socket.connect = refuse
    if mode != "sync":
        import asyncio
    t1 = time.perf_counter()
    if script in ("kernel", "cards"):
        import types

        ipython = types.ModuleType("IPython")
        ipython.get_ipython = lambda: types.SimpleNamespace(config={"IPKernelApp": {}})
        sys.modules["IPython"] = ipython
        os.environ["TIF1_PRELOAD_IMPORTS"] = "1" if script == "kernel" else "0"
    import tif1

    out: dict = {}
    if script in ("kernel", "cards"):
        start = time.perf_counter()
        import tif1.jupyter  # noqa: F401 - the import is what is timed

        out["import_jupyter"] = (time.perf_counter() - start) * 1000

    def note(name, start):
        out[name] = (time.perf_counter() - start) * 1000

    sync_expr, async_expr = SCRIPTS[script]
    code = (async_expr if mode == "async" else sync_expr).removeprefix("await ")

    def session():
        return tif1.get_session(2025, 4, "R", lib=lib)

    def run_sync():
        for label in ("first", "second", "new_session"):
            if label != "second":
                start = time.perf_counter()
                s = session()
                if label == "first":
                    note("get_session", start)
            start = time.perf_counter()
            eval(f"s.{code}", {"s": s})
            note(label, start)

    async def main():
        if mode == "loop":
            run_sync()
            return
        for label in ("first", "second", "new_session"):
            if label != "second":
                start = time.perf_counter()
                s = session()
                if label == "first":
                    note("get_session", start)
            start = time.perf_counter()
            await eval(f"s.{code}", {"s": s})
            note(label, start)

    if mode == "sync":
        run_sync()
    else:
        asyncio.run(main())
    out["tif1_total"] = (time.perf_counter() - t1) * 1000
    out["total"] = (time.perf_counter() - t0) * 1000
    watched = (
        "asyncio",
        "nest_asyncio2",
        "ssl",
        "niquests",
        "tif1.async_fetch",
        "numpy",
        "pandas",
        "pyarrow",
        "polars",
    )
    out["mods"] = [m for m in watched if m in sys.modules]
    out["net"] = len(attempts)
    print("@@" + json.dumps(out))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--child", nargs=3)
    parser.add_argument("--lib", default="polars")
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--online", action="store_true")
    parser.add_argument("--arms", default="")
    parser.add_argument("--modes", default="sync,loop,async")
    parser.add_argument("--scripts", default=",".join(SCRIPTS))
    parser.add_argument("--out")
    args = parser.parse_args()
    if args.child:
        child(*args.child)
        return
    arms = dict(a.split("=", 1) for a in args.arms.split(",") if a) or {
        "tree": os.environ.get("PYTHONPATH", "src")
    }
    summary: dict = {}
    for script in args.scripts.split(","):
        cells = [(arm, mode) for mode in args.modes.split(",") for arm in arms]
        runs: dict = {cell: [] for cell in cells}
        for i in range(args.runs):
            for cell in cells if i % 2 == 0 else cells[::-1]:
                env = dict(
                    os.environ,
                    PYTHONPATH=arms[cell[0]],
                    TIF1_OFFLINE_MODE="false" if args.online else "true",
                )
                start = time.perf_counter()
                proc = subprocess.run(
                    [sys.executable, __file__, "--child", script, cell[1], args.lib],
                    capture_output=True,
                    text=True,
                    env=env,
                    check=False,
                )
                wall = (time.perf_counter() - start) * 1000
                line = next((x[2:] for x in proc.stdout.splitlines() if x.startswith("@@")), None)
                if line is None:
                    raise RuntimeError(f"{script} {cell}: {proc.stderr[-1500:]}")
                runs[cell].append({"wall": wall, **json.loads(line)})
        print(f"== {script} [{args.lib}] {'online, network refused' if args.online else 'offline'}")
        for cell, rows in runs.items():
            med = {
                k: round(statistics.median(r[k] for r in rows), 1)
                for k in rows[0]
                if isinstance(rows[0][k], (int, float))
            }
            line = f"  {cell[0]:10}{cell[1]:6} {med} {rows[-1]['mods']}"
            other = (next(iter(arms)), cell[1])
            if cell != other:
                wins = {
                    k: sum(r[k] < c[k] for r, c in zip(rows, runs[other], strict=True))
                    for k in ("wall", "first", "second", "new_session")
                }
                line += f" won {wins} of {args.runs}"
                med["won"] = wins
            summary[f"{script}/{cell[1]}/{cell[0]}"] = med
            print(line, flush=True)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as handle:
            json.dump(
                {"lib": args.lib, "runs": args.runs, "online": args.online, "cells": summary},
                handle,
                indent=1,
            )
            handle.write("\n")


if __name__ == "__main__":
    main()
