"""CPU and wall time of a warm pandas session start, several trees interleaved (Mycenae).

Wall time of the pandas import spreads by 50 ms, so a change of a few ms needs CPU time and
an A/A arm: pass a tree with unchanged source as a third arm to see the noise.

    TIF1_CACHE_DIR=... python tools/perf/mycenae_startup_cpu.py ROUNDS NAME=SRC NAME=SRC ...

The first arm is the control. Prints medians, the lowest run and the rounds won.
"""

import os
import resource
import statistics
import subprocess
import sys
import time

CODE = (
    "import tif1\ns = tif1.get_session(2025, 'Bahrain Grand Prix', 'Race', lib='pandas')\ns.laps\n"
)
rounds, arms = int(sys.argv[1]), dict(a.split("=", 1) for a in sys.argv[2:])
names = list(arms)
runs: dict[str, list[tuple[float, float]]] = {name: [] for name in names}
for i in range(rounds):
    shift = i % len(names)
    for name in names[shift:] + names[:shift]:
        env = dict(os.environ, PYTHONPATH=arms[name], TIF1_OFFLINE_MODE="true")
        before, start = resource.getrusage(resource.RUSAGE_CHILDREN), time.perf_counter()
        subprocess.run([sys.executable, "-c", CODE], env=env, check=True)
        wall, after = time.perf_counter() - start, resource.getrusage(resource.RUSAGE_CHILDREN)
        cpu = after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime
        runs[name].append((cpu * 1000, wall * 1000))
for name in names:
    for k, label in enumerate(("cpu", "wall")):
        mine, base = [r[k] for r in runs[name]], [r[k] for r in runs[names[0]]]
        won = sum(m < b for m, b in zip(mine, base, strict=True))
        median, low = statistics.median(mine), min(mine)
        print(f"{name:10} {label:5} median {median:6.1f}  min {low:6.1f}  won {won}/{rounds}")
