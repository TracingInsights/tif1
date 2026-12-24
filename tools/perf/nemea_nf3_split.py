"""Nemea NF3: where a warm pandas ``fetch_all_laps_telemetry()`` spends its time, and its floor.

Each round starts fresh processes. The ``tif1`` arm runs the user's script and times its steps
from the inside: interpreter + imports, ``get_session``, ``laps``, then the call itself, split into
submitting the reads, waiting for rows, group decode, per-lap frame builds and the rest. The ``floor`` arm does the least the call can do: import pandas, read the same 20 rows (``blobopen``, 4 readers at a
time as tif1 does), decompress and widen them on 8 threads, and nothing else. The rows are widened with
tif1's own ``frame_narrow`` (numpy only).

``*_split`` arms carry the timers (they add about 1 ms); read the totals from the plain arms.

Usage: TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
    python tools/perf/nemea_nf3_split.py [--rounds 9] [--src name=<tree>/src ...]
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

TIF1 = """
import time; T0=time.perf_counter()
import gc,json,threading
import tif1
T1=time.perf_counter()
s=tif1.get_session(2025,4,'R',lib='pandas')
T2=time.perf_counter()
s.laps
T3=time.perf_counter()
from tif1 import cache as C
from tif1.core_utils import frame_codec as F
acc={}
main=threading.current_thread()
def wrap(ns,name,key,only_main=True):
    fn=getattr(ns,name)
    def w(*a,**k):
        if only_main and threading.current_thread() is not main: return fn(*a,**k)
        t=time.perf_counter()
        try: return fn(*a,**k)
        finally: acc[key]=acc.get(key,0)+(time.perf_counter()-t)*1000
    setattr(ns,name,w)
if DETAIL:
    wrap(C,'_submit_frame_row_reads','submit')
    wrap(F.DriverFrameSource,'__init__','group_decode')
    wrap(F.DriverFrameSource,'frames','lap_frames')
    wrap(F,'_decode_str','of_it_str')
    wrap(F,'_direct_blocks_ok','of_it_probe')
    wrap(type(s),'_telemetry_lap_refs','lap_refs')
    orig=C._completed_frame_rows
    def rows(p):
        it=orig(p)
        while True:
            t=time.perf_counter()
            try: r=next(it)
            except StopIteration:
                acc['wait_rows']=acc.get('wait_rows',0)+(time.perf_counter()-t)*1000; return
            acc['wait_rows']=acc.get('wait_rows',0)+(time.perf_counter()-t)*1000
            yield r
    C._completed_frame_rows=rows
gc0=sum(g['collections'] for g in gc.get_stats())
t=time.perf_counter()
m=s.fetch_all_laps_telemetry()
T4=time.perf_counter()
m2=s.fetch_all_laps_telemetry()
T5=time.perf_counter()
acc.update(import_tif1=(T1-T0)*1e3,get_session=(T2-T1)*1e3,laps=(T3-T2)*1e3,call=(T4-t)*1e3,second=(T5-T4)*1e3,
  gcs=sum(g['collections'] for g in gc.get_stats())-gc0,frames=len(m))
print(json.dumps(acc))
"""
FLOOR = """
import time; T0=time.perf_counter()
import os,json,sqlite3
import pandas
import pyarrow as pa
from concurrent.futures import ThreadPoolExecutor
from tif1.core_utils import frame_narrow
T1=time.perf_counter()
P=os.environ['TIF1_CACHE_DIR']+'/cache.sqlite'
def con():
    c=sqlite3.connect('file:'+P+'?mode=ro',uri=True,check_same_thread=False)
    c.execute('pragma mmap_size=2147418112'); return c
c=con()
ids=[r[0] for r in c.execute("select rowid from telemetry_frames_drv where year=2025 and gp like '%Bahrain%' and session='Race'")]
k=pa.Codec('lz4'); pool=pa.system_memory_pool()
import threading
loc=threading.local()
def rd(i):
    cc=getattr(loc,'c',None)
    if cc is None: cc=loc.c=con()
    with slots, cc.blobopen('telemetry_frames_drv','frame',i,readonly=True) as h: b=h.read()
    if b[:4]==b'TF1\\x03':
        plan,inner=frame_narrow.split_row(b)
        buf=k.decompress(inner,decompressed_size=plan[0],memory_pool=pool)
        frame_narrow.expand(plan,buf); return buf
    return k.decompress(b,decompressed_size=int.from_bytes(b[6:14],'little'),memory_pool=pool)
ex=ThreadPoolExecutor(8); slots=threading.Semaphore(4)
t=time.perf_counter()
out=list(ex.map(rd,ids))
T2=time.perf_counter()
print(json.dumps(dict(import_all=(T1-T0)*1e3,call=(T2-t)*1e3,rows=len(out),mb=sum(memoryview(b).nbytes for b in out)/1e6)))
"""


def main() -> None:
    root = Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=9)
    parser.add_argument("--src", action="append", default=[], help="name=<tree>/src")
    parser.add_argument("--plain", action="store_true", help="only the plain arms, no timers")
    args = parser.parse_args()
    trees = dict(item.split("=", 1) for item in args.src) or {
        "control": str(root.parent / "control_nohuge" / "src"),
        "candidate": str(root / "src"),
    }
    arms: dict[str, tuple[str, str]] = {}
    for name, src in trees.items():
        arms[name] = (TIF1.replace("DETAIL", "False"), src)
        if not args.plain:
            arms[f"{name}_split"] = (TIF1.replace("DETAIL", "True"), src)
    arms["floor"] = (FLOOR, next(iter(trees.values())))
    seen: dict[str, dict[str, list[float]]] = {name: {} for name in arms}
    names = list(arms)
    for i in range(args.rounds + 1):
        order = names[i % len(names) :] + names[: i % len(names)]  # each arm runs in each place
        for name in order if i % 2 else reversed(order):
            code, src = arms[name]
            started = time.perf_counter()
            run = subprocess.run(
                [sys.executable, "-c", code],
                capture_output=True,
                text=True,
                env={**os.environ, "PYTHONPATH": src},
                check=False,
            )
            wall = (time.perf_counter() - started) * 1000
            if run.returncode:
                raise SystemExit(f"{name}: {run.stderr[-800:]}")
            if i:  # the first round only warms files
                for key, value in {**json.loads(run.stdout), "wall": wall}.items():
                    seen[name].setdefault(key, []).append(value)
    for name, steps in seen.items():
        print(name)
        for key, values in steps.items():
            line = f"  {key:14} median {statistics.median(values):8.2f}  min {min(values):8.2f}"
            base = seen[next(iter(arms))].get(key, [])
            if key in ("call", "wall") and len(base) == len(values):
                won = sum(b < a for a, b in zip(base, values, strict=True))
                line += f"  below the first arm {won}/{len(values)}"
            print(line)


if __name__ == "__main__":
    main()
