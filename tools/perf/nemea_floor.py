"""Floor of the warm scripts: what the process, the imports and the raw bytes cost without tif1.

Fresh processes, interleaved, whole-process wall in ms (median and minimum). The `floor_*`
arms never import tif1: they start Python, import the dataframe library, read the same cache rows and
decompress them. The `tif1_*` arms are the scripts users write.

Usage: PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
    python tools/perf/nemea_floor.py [--rounds 7]
"""

import argparse
import os
import statistics
import subprocess
import sys
import time

READ = """
import sqlite3,os
c=sqlite3.connect('file:'+os.environ['TIF1_CACHE_DIR']+'/cache.sqlite?mode=ro',uri=True)
c.execute('pragma mmap_size=2147418112')
def rows(t,g): return [r[0] for r in c.execute(f"select frame from {t} where year=2025 and gp like '%Bahrain%' and session='Race' limit {g}")]
"""
LZ4 = """
import pyarrow as pa
from concurrent.futures import ThreadPoolExecutor
k=pa.Codec('lz4'); M=bytes([4,34,77,24])
def un(b):
    i=b.find(M,0,4096); return k.decompress(b[i:],int.from_bytes(b[i+6:i+14],'little'))
def unall(rs):
    with ThreadPoolExecutor(8) as p: return list(p.map(un,rs))
"""
PL = """
import polars as pl,io
from concurrent.futures import ThreadPoolExecutor
def rd(b): return pl.read_ipc_stream(b[8:])
def rdall(rs):
    with ThreadPoolExecutor(4) as p: return list(p.map(rd,rs))
"""
S = "import tif1\ns=tif1.get_session(2025,4,'R',lib='{lib}')\n"
LOOP = "[s.laps.pick_drivers(d).pick_fastest().get_car_data() for d in s.drivers]"
ARMS = {
    "python": "pass",
    "floor_pandas_import": "import pandas",
    "floor_polars_import": "import polars",
    "floor_pandas_all_rows": "import pandas\n"
    + READ
    + LZ4
    + "assert len(unall(rows('telemetry_frames_drv',20)))==20",
    "floor_polars_all_rows": READ
    + PL
    + "assert len(rdall(rows('telemetry_frames_pl_ipc',20)))==20",
}
for lib in ("pandas", "polars"):
    s = S.format(lib=lib)
    ARMS[f"tif1_{lib}_get_session"] = s
    ARMS[f"tif1_{lib}_laps_results"] = s + "s.laps; s.results"
    ARMS[f"tif1_{lib}_fastest_tel"] = (
        s + "s.laps.pick_drivers('VER').pick_fastest().get_telemetry()"
    )
    ARMS[f"tif1_{lib}_fastest_loop"] = s + LOOP
    ARMS[f"tif1_{lib}_car_data_all"] = s + "[s.car_data[d] for d in s.drivers]"
    ARMS[f"tif1_{lib}_all_tel"] = s + "s.fetch_all_laps_telemetry()"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=7)
    parser.add_argument("--other-src", help="a second tree: its tif1 arms run beside the first's")
    args = parser.parse_args()
    if args.other_src:
        own = dict(ARMS)
        ARMS.clear()
        for name, code in own.items():  # the two arms of a script run one after the other
            ARMS[name] = code
            if name.startswith("tif1_"):
                ARMS[f"{name}@other"] = code
    other = {**os.environ, "PYTHONPATH": args.other_src or ""}
    walls: dict[str, list[float]] = {name: [] for name in ARMS}
    for i in range(args.rounds + 1):
        for name in ARMS if i % 2 else reversed(ARMS):
            t = time.perf_counter()
            r = subprocess.run(
                [sys.executable, "-c", ARMS[name]],
                capture_output=True,
                text=True,
                env=other if name.endswith("@other") else os.environ,
                check=False,
            )
            if r.returncode:
                raise SystemExit(f"{name}: {r.stderr[-600:]}")
            if i:  # the first round only warms files
                walls[name].append((time.perf_counter() - t) * 1000)
    for name, w in walls.items():
        line = f"{name:32} median {statistics.median(w):7.0f}  min {min(w):7.0f}"
        own_walls = walls.get(name.removesuffix("@other"), w)
        if own_walls is not w:
            won = sum(a < b for a, b in zip(own_walls, w, strict=True))
            line += f"  first tree faster in {won} of {len(w)}"
        print(line)


if __name__ == "__main__":
    main()
