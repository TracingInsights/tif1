"""all_tel on polars: control on rows pyarrow wrote, candidate on rows the new writer wrote (M11 + M12)."""

import os
import statistics
import subprocess
import sys
import time

R, py, n = sys.argv[1], sys.argv[2], int(sys.argv[3])
code = """
import time, tif1
s = tif1.get_session(2025, "Bahrain Grand Prix", "Race", lib="polars")
t = time.perf_counter(); d = s.fetch_all_laps_telemetry(); print((time.perf_counter() - t) * 1000, len(d))
"""
arms = {
    "control": ("control/src", "cache/fin_rows_ctl"),
    "candidate": ("integ/src", "cache/fin_rows"),
    "cand_old_rows": ("integ/src", "cache/fin_rows_ctl"),
}
runs = {a: [] for a in arms}
for i in range(n):
    order = list(arms) if i % 2 == 0 else list(arms)[::-1]
    for a in order:
        src, cache = arms[a]
        env = dict(
            os.environ,
            PYTHONPATH=f"{R}/{src}",
            TIF1_CACHE_DIR=f"{R}/{cache}",
            TIF1_OFFLINE_MODE="true",
        )
        t = time.perf_counter()
        out = subprocess.run(
            [py, "-c", code], env=env, capture_output=True, text=True, check=True
        ).stdout.split()
        runs[a].append((float(out[0]), (time.perf_counter() - t) * 1000))
        assert out[1] == out[1]
for a, r in runs.items():
    w = [sum(x[k] < c[k] for x, c in zip(r, runs["control"])) for k in (0, 1)]
    print(
        f"{a:14} call {statistics.median(x[0] for x in r):7.1f} (won {w[0]}/{n})  wall {statistics.median(x[1] for x in r):7.1f} (won {w[1]}/{n})"
    )
