"""Readers for the pooled polars tier read, fresh processes, interleaved (Mycenae M11).

    TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true python tools/perf/m11/probe_ipc_pool.py [reps] [variants]

The control tree is ``../control/src`` beside this checkout, or the path in
``M11_CONTROL_SRC``. Each variant replaces the read step of ``Cache._get_polars_ipc_frames`` in a
polars ``all_tel`` process. Prints medians (min) of the tier read, the whole
``fetch_all_laps_telemetry()``, the thread count after it and the process wall.

control        the tree as it is
cursor_stream  rows through the cursor loop, stream reader in the pool (E6)
fetchall_stream  rows fetched first, then the stream reader in the pool
blob_ipc       each worker reads its row with blobopen, then ``pl.read_ipc``
blob_stream    each worker reads its row with blobopen, then the stream reader
serial_stream  rows fetched first, stream reader on the calling thread
tree           this checkout's own reader (every other variant runs on the control)
"""

import json
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
CONTROL_SRC = os.environ.get("M11_CONTROL_SRC", str(ROOT.parent / "control" / "src"))

CHILD = r"""
import json, os, sys, time
import tif1
from tif1 import cache as c
variant, readers = sys.argv[1], int(sys.argv[2])
out = {}
s = tif1.get_session(2025, "Bahrain Grand Prix", "Race", lib="polars")
s.laps
import polars as pl
from polars._plr import PyDataFrame
T = c._POLARS_IPC_TABLE

def stream(data):
    return pl.DataFrame._from_pydf(PyDataFrame.read_ipc_stream(data, None, None, None, None, False))

def read(self, year, gp, session, driver_laps):
    from concurrent.futures import ThreadPoolExecutor
    wanted = dict.fromkeys(d for d, _ in driver_laps)
    marks = ", ".join("?" for _ in wanted)
    where = f"WHERE year = ? AND gp = ? AND session = ? AND driver IN ({marks})"
    params = (year, gp, session, *wanted)
    conn = self.conn
    if variant.startswith("blob"):
        index = conn.execute(f"SELECT driver, laps, rowid FROM {T} {where}", params).fetchall()
        def one(row):
            with self._reader_slots:
                rc = self._open_reader()
                with rc.blobopen(T, "frame", row[2], readonly=True) as h:
                    if variant == "blob_stream":
                        h.seek(8)
                    blob = h.read()
                self._release_reader(rc)
            return row[0], row[1], (stream if variant == "blob_stream" else pl.read_ipc)(blob)
        with ThreadPoolExecutor(readers) as pool:
            rows = list(pool.map(one, index))
    else:
        q = f"SELECT driver, laps, frame FROM {T} {where}"
        def one(row):
            return row[0], row[1], stream(row[2][8:])
        if variant == "serial_stream":
            rows = [one(r) for r in conn.execute(q, params).fetchall()]
        else:
            with ThreadPoolExecutor(readers) as pool:
                src = conn.execute(q, params)
                if variant == "fetchall_stream":
                    src = src.fetchall()
                rows = [f.result() for f in [pool.submit(one, r) for r in src]]
    combined = pl.concat([r[2] for r in rows], how="vertical", rechunk=False)
    res, offset = {}, 0
    for driver, laps, _ in rows:
        for lap, n in json.loads(laps):
            res[(driver, lap)] = combined.slice(offset, n)
            offset += n
    return res

fn = c.Cache._get_polars_ipc_frames if variant in ("control", "tree") else read
def timed(self, *a):
    t = time.perf_counter()
    try:
        return fn(self, *a)
    finally:
        out["tier_read"] = (time.perf_counter() - t) * 1000
c.Cache._get_polars_ipc_frames = timed
t = time.perf_counter()
df = s.fetch_all_laps_telemetry()
out["all_tel"] = (time.perf_counter() - t) * 1000
out["threads"] = len(os.listdir("/proc/self/task"))
out["height"] = len(df)
out["pyarrow"] = int("pyarrow" in sys.modules)
print("@@" + json.dumps(out))
"""

if not Path(CONTROL_SRC, "tif1").is_dir():
    sys.exit(f"no control tree at {CONTROL_SRC}: set M11_CONTROL_SRC")
reps = int(sys.argv[1]) if len(sys.argv) > 1 else 9
names = (
    sys.argv[2]
    if len(sys.argv) > 2
    else "control,cursor_stream,fetchall_stream,blob_ipc,blob_stream,serial_stream"
).split(",")
runs: dict = {n: [] for n in names}
for i in range(reps):
    for name in names if i % 2 == 0 else names[::-1]:
        variant, _, workers = name.partition(":")
        src = str(ROOT / "src") if variant == "tree" else CONTROL_SRC
        t = time.perf_counter()
        p = subprocess.run(
            [sys.executable, "-c", CHILD, variant, workers or "8"],
            capture_output=True,
            text=True,
            check=False,
            env=dict(os.environ, PYTHONPATH=src),
        )
        wall = (time.perf_counter() - t) * 1000
        line = next((x[2:] for x in p.stdout.splitlines() if x.startswith("@@")), None)
        if line is None:
            sys.exit(f"{name}: {p.stderr[-2000:]}")
        runs[name].append(json.loads(line) | {"wall": wall})
for name, recs in runs.items():
    cells = []
    for key in recs[0]:
        vals = [r[key] for r in recs]
        cells.append(f"{key}={statistics.median(vals):.0f} ({min(vals):.0f})")
    wins = sum(a["wall"] < b["wall"] for a, b in zip(recs, runs[names[0]], strict=True))
    print(f"{name:18} {'  '.join(cells)}  wall won {wins}/{reps}", flush=True)
