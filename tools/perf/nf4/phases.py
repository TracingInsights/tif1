"""Named parts of a warm polars ``fetch_all_laps_telemetry()`` script and its floor (Nemea NF4).

    PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
        python tools/perf/nf4/phases.py [--rounds 9] [--arms tif1,floor8] [--control-src DIR]

Every run is a fresh process, arms interleaved. Parts are consecutive points on
one clock that starts when the parent spawns the child, so they add up to the
wall. ``tif1`` runs the tree in PYTHONPATH, ``control`` (always added) the tree
in ``--control-src``, ``floorN`` imports polars and reads the same rows with the
same reader in N threads, without tif1.
``name=DIR`` runs another source tree.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

TIF1 = r"""
import time; T=[("python",time.time())]
def mark(n): T.append((n,time.time()))
import json,os,sys,resource
import tif1
mark("import tif1")
s=tif1.get_session(2025,"Bahrain Grand Prix","Race",lib="polars")
mark("get_session")
import polars
mark("import polars (rest)")
s.laps
mark("laps")
from tif1 import cache as c
P={}
f=c.Cache._get_polars_ipc_frames
def timed(self,*a):
    t=time.time(); r=f(self,*a); P["tier"]=(t,time.time()); return r
c.Cache._get_polars_ipc_frames=timed
u0=resource.getrusage(resource.RUSAGE_SELF)
df=s.fetch_all_laps_telemetry()
end=time.time()
u1=resource.getrusage(resource.RUSAGE_SELF)
T+= [("refs, before the tier",P["tier"][0]),("tier read + slices",P["tier"][1]),("adopt, memo",end)]
"""
FLOOR = r"""
import time; T=[("python",time.time())]
def mark(n): T.append((n,time.time()))
import json,os,sys,resource
import polars as pl
from polars._plr import PyDataFrame
mark("import polars (rest)")
import sqlite3
from concurrent.futures import ThreadPoolExecutor
db="file:"+os.environ["TIF1_CACHE_DIR"]+"/cache.sqlite?mode=ro"
def con():
    k=sqlite3.connect(db,uri=True,check_same_thread=False); k.execute("pragma mmap_size=2147418112"); return k
u0=resource.getrusage(resource.RUSAGE_SELF)
m=con()
rows=m.execute("select rowid from telemetry_frames_pl_ipc where year=2025 and gp like '%Bahrain%' and session='Race'").fetchall()
def one(r):
    k=con()
    h=k.blobopen("telemetry_frames_pl_ipc","frame",r[0],readonly=True); h.seek(8)
    return PyDataFrame.read_ipc_stream(h.read(),None,None,None,None,False)
with ThreadPoolExecutor(WORKERS) as p: df=list(p.map(one,rows))
assert len(df)==20
u1=resource.getrusage(resource.RUSAGE_SELF)
mark("tier read + slices")
"""
TAIL = r"""
sys.stdout.write("@@"+json.dumps({"t":T,"cpu":1e3*(u1.ru_utime+u1.ru_stime-u0.ru_utime-u0.ru_stime),
 "sys":1e3*(u1.ru_stime-u0.ru_stime),"minflt":u1.ru_minflt-u0.ru_minflt,"rss":u1.ru_maxrss/1024,
 "numpy":int("numpy" in sys.modules),"threads":len(os.listdir("/proc/self/task")),"end":time.time()})+"\n"); sys.stdout.flush()
"""


def run(arm: str, control: str) -> dict:
    env = dict(os.environ)
    if arm.startswith("floor"):
        code = FLOOR.replace("WORKERS", arm[5:]) + TAIL
    else:
        code = TIF1 + TAIL
        if arm == "control" or "=" in arm:
            env["PYTHONPATH"] = str(Path(arm.partition("=")[2] or control).resolve())
    t0 = time.time()
    p = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, env=env, check=False
    )
    t1 = time.time()
    if p.returncode:
        raise SystemExit(f"{arm}: {p.stderr[-1500:]}")
    r = json.loads(p.stdout.split("@@", 1)[1])
    out: dict = {}
    last = t0
    for name, at in r["t"]:
        out[name] = (at - last) * 1000
        last = at
    out["exit"] = (t1 - last) * 1000
    out["WALL"] = (t1 - t0) * 1000
    for k in ("cpu", "sys", "minflt", "rss", "numpy", "threads"):
        out["  read " + k] = r[k]
    return out


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=9)
    parser.add_argument("--arms", default="tif1,floor8")
    parser.add_argument("--control-src", default="../control/src")
    args = parser.parse_args()
    arms = args.arms.split(",")
    if "control" not in arms and Path(args.control_src).is_dir():
        arms.insert(0, "control")
    runs: dict = {a: [] for a in arms}
    for i in range(args.rounds + 1):
        for a in arms if i % 2 else arms[::-1]:
            r = run(a, args.control_src)
            if i:
                runs[a].append(r)
    names = list(dict.fromkeys(k for a in arms for k in runs[a][0]))
    print(f"{'median (min), ms':28}" + "".join(f"{a.partition('=')[0]:>18}" for a in arms))
    for n in names:
        cells = ""
        for a in arms:
            v = [r[n] for r in runs[a] if n in r]
            cells += f"{f'{statistics.median(v):.1f} ({min(v):.1f})' if v else '-':>18}"
        print(f"{n:28}{cells}")
    base = runs[arms[0]]
    for a in arms[1:]:
        print(
            f"{a}: wall lower than {arms[0]} in",
            sum(x["WALL"] < y["WALL"] for x, y in zip(runs[a], base, strict=True)),
            "of",
            args.rounds,
        )


if __name__ == "__main__":
    main()
