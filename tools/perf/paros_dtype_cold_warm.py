"""Paros: do the pandas telemetry frames have the same dtypes on a first read and from the cache?

    python tools/perf/paros_dtype_cold_warm.py --cache <primed cache folder> --srcs control=<src>,merged=src

For every tree the primed cache is copied to a temporary folder and read offline by fresh processes:

- `stored`: the frame rows as they are in the primed cache.
- `built`: the frame rows deleted, so the frames are built from the lap payloads (as after a download).
- `reread`: the next process, which reads the rows that `built` wrote.

Each process prints the row count and the dtypes of the text columns for several public reads. A difference between
`built` and `reread` is a bug of that tree. A difference between `stored` and `reread` alone means that
the primed cache was written by another version. Needs about 300 MB of disk per tree for the copy; it is
deleted at the end.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

CHILD = r"""
import json, sys
import tif1
s = tif1.get_session(2025, "Bahrain Grand Prix", "Race", lib="pandas")
mode = sys.argv[1]
if mode.startswith("load+"):
    s.load()
    mode = mode[5:]
laps = s.laps
out = {}
def note(name, frame):
    out[name] = {"rows": len(frame), **{c: str(frame[c].dtype) for c in TEXT if c in frame.columns}}
TEXT = ("Driver", "Status", "Source", "DriverAhead")
def fastest(d):
    return laps.pick_driver(d).pick_fastest()
if mode == "driver_tel":
    for d in ("VER", "LEC", "NOR"):
        note(f"{d} driver_tel", laps.pick_driver(d).telemetry)
elif mode == "car_pad":
    for d in ("ALB", "ALO", "ANT", "BEA"):
        note(f"{d} car_pad", fastest(d).get_car_data(pad=1, pad_side="both"))
elif mode == "tel_then_pad":
    for d in ("ALB", "ALO", "ANT", "BEA"):
        lap = fastest(d)
        note(f"{d} tel", lap.get_telemetry())
        note(f"{d} car", lap.get_car_data())
        note(f"{d} pos", lap.get_pos_data())
        note(f"{d} car_pad", lap.get_car_data(pad=1, pad_side="both"))
elif mode == "sequence":
    note("fastest_lap_tel", s.get_fastest_lap_tel())
    for d in ("VER", "LEC", "NOR"):
        note(f"{d} driver_tel", laps.pick_driver(d).telemetry)
        note(f"{d} fastest_tel", s.get_driver(d).get_fastest_lap_tel())
    for d in ("ALB", "ALO", "ANT", "BEA"):
        lap = fastest(d)
        note(f"{d} tel", lap.get_telemetry())
        note(f"{d} car_pad", lap.get_car_data(pad=1, pad_side="both"))
elif mode == "all":
    frames = s.fetch_all_laps_telemetry()
    out["laps"] = {"rows": len(frames)}
    for d in ("VER", "ALB"):
        note(f"{d} lap 5", frames[(d, 5)])
        note(f"{d} driver_tel", laps.pick_driver(d).telemetry)
        note(f"{d} car_pad", fastest(d).get_car_data(pad=1, pad_side="both"))
print(json.dumps(out))
"""
MODES = (
    "driver_tel",
    "car_pad",
    "tel_then_pad",
    "sequence",
    "all",
    "load+driver_tel",
    "load+car_pad",
)


def _run(src: str, cache: Path, mode: str) -> dict:
    env = {
        **os.environ,
        "PYTHONPATH": str(Path(src).resolve()),
        "TIF1_CACHE_DIR": str(cache),
        "TIF1_OFFLINE_MODE": "true",
    }
    done = subprocess.run(
        [sys.executable, "-c", CHILD, mode], env=env, capture_output=True, text=True, check=False
    )
    if done.returncode:
        raise SystemExit(done.stderr[-2000:])
    return json.loads(done.stdout.strip().splitlines()[-1])


def _drop_frames(cache: Path) -> None:
    conn = sqlite3.connect(cache / "cache.sqlite")
    names = [
        row[0]
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'telemetry%frames%'"
        )
    ]
    for name in names:
        conn.execute(f'DELETE FROM "{name}"')
    conn.commit()
    conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", required=True)
    parser.add_argument("--srcs", default="tree=src")
    args = parser.parse_args()
    for arm in args.srcs.split(","):
        name, src = arm.split("=", 1)
        print(f"== {name}")
        for mode in MODES:
            with tempfile.TemporaryDirectory(dir=Path(args.cache).resolve().parent) as tmp:
                cache = Path(tmp) / "cache"
                shutil.copytree(args.cache, cache)
                reads = {"stored": _run(src, cache, mode)}
                _drop_frames(cache)
                reads["built"] = _run(src, cache, mode)
                reads["reread"] = _run(src, cache, mode)
            for surface in reads["built"]:
                values = {state: reads[state][surface] for state in reads}
                if len({json.dumps(value) for value in values.values()}) == 1:
                    print(f"  {mode:15} {surface:16} same    {values['built']}")
                    continue
                print(f"  {mode:15} {surface:16} DIFFERS")
                for state, value in values.items():
                    print(f"        {state:7} {value}")


if __name__ == "__main__":
    main()
