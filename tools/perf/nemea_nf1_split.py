"""Warm pandas `get_session` + `laps` + `results`: floors, and the gap in named parts.

Every arm is a fresh process, interleaved, order flipped each round. Prints the median and
minimum in ms of the process wall, and of each part timed inside the process.

- `python`, `pandas`, `pandas_gc`: start-up alone, `import pandas`, the same with the garbage
  collector suspended during the import and its objects frozen at exit, as tif1 does. The last one
  is the fair floor: a plain `import pandas` spends ~75 ms more, mostly at exit.
- `bytes`: `pandas_gc`, then read, decompress and decode the rows the script needs, without tif1.
- `modules`: `pandas_gc`, then the import of tif1's modules that are left to load.
- `script`: the script, with only four outer timers.
- `split`: the script with a timer around each inner function (self time, children subtracted).
- `mech`: what `results` pulled in: pyarrow's pandas shim, bytes from Arrow's default pool.

Usage: TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true python tools/perf/nemea_nf1_split.py \
    [--rounds 9] [--arms script,split] [--trees control=/path/src,candidate=/path/src]

The tif1 arms run once per tree (default: `PYTHONPATH`). Do not edit a tree while it is measured.

`compact_stall` is the change of the machine-wide counter during the part: above 0 the kernel was
compacting memory inside a page fault. Other processes move it too.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import time

GC_IMPORT = """
import atexit, gc; atexit.register(gc.freeze)
gc.disable(); import pandas; gc.freeze(); gc.unfreeze(); gc.enable()
"""
BYTES = (
    GC_IMPORT
    + """
import os, pickle, sqlite3, lz4.frame, orjson, zlib, zstandard
c = sqlite3.connect(os.environ["TIF1_CACHE_DIR"] + "/cache.sqlite")
def json_row(key):
    b = c.execute("select data from cache where key=?", (key,)).fetchone()[0]
    b = b if isinstance(b, bytes) else b.encode()
    if b[:4] == b"\\x28\\xb5\\x2f\\xfd": b = zstandard.ZstdDecompressor().decompress(b)
    elif b[:1] == b"\\x78": b = zlib.decompress(b)
    return b
b = c.execute("select frame from laps_frames where year=2025 and gp='Bahrain%20Grand%20Prix' and session='Race'").fetchone()[0]
raw = lz4.frame.decompress(b)
for k in ("2025/Bahrain%20Grand%20Prix/Race/drivers.json", "stats/2025/events.json", "stats/2025/bahrain-grand-prix/results.json"):
    json_row(k)
"""
)
SCRIPT = """
import time; T0 = time.perf_counter()
import json, sys
out = {}
def stalls():
    with open("/proc/vmstat") as f:
        return next(int(x.split()[1]) for x in f if x.startswith("compact_stall"))
def step(name, fn):
    t = time.perf_counter(); r = fn(); out[name] = (time.perf_counter() - t) * 1e3; return r
def imp():
    global tif1
    import tif1, tif1.core
step("import_tif1_core", imp)
def models():
    from tif1.core_utils.lazy_import import import_promoted
    step("import_pandas", lambda: import_promoted("pandas"))
    step("import_models", lambda: import_promoted("tif1.models"))
if "--split" in sys.argv: models()
%s
s = step("get_session", lambda: tif1.get_session(2025, 4, "R", lib="pandas"))
step("laps", lambda: s.laps)
v = stalls()
step("results", lambda: s.results)
out["compact_stall"] = stalls() - v
out["in_process"] = (time.perf_counter() - T0) * 1e3
"""
WRAP = """
import functools
stack = []
def wrap(owner, name, label):
    fn = getattr(owner, name)
    @functools.wraps(fn)
    def timed(*a, **k):
        t = time.perf_counter(); stack.append(0.0)
        try: return fn(*a, **k)
        finally:
            d = (time.perf_counter() - t) * 1e3; inner = stack.pop()
            out[label] = out.get(label, 0.0) + d - inner
            if stack: stack[-1] += d
    setattr(owner, name, timed)
import tif1.cache as c, tif1.core as k, tif1.core_utils.ergast_results as e
wrap(c.Cache, "_init_sqlite", "  sqlite_open"); wrap(c.Cache, "get_laps_frame", "  laps_row")
wrap(k, "_resolve_gp_name", "  resolve_event"); wrap(k.Session, "__init__", "  session_init")
wrap(k.Session, "_resolve_cached_ergast_payload", "  ergast_lookup")
wrap(k.Session, "_prefetch_session_tables", "  session_tables")
wrap(e, "order_driver_rows", "  order_rows"); wrap(e, "merge_ergast_rows", "  merge_rows")
wrap(e, "_result_columns", "  result_columns"); wrap(e, "_results_frame_from_rows", "  results_frame")
"""
MECH = """
import pyarrow as pa
out = {"shim": float("pyarrow.pandas_compat" in sys.modules), "pool_bytes": float(pa.default_memory_pool().max_memory() or 0)}
"""
DUMP = "\nprint(json.dumps(out))\n"
MODULES = (
    GC_IMPORT
    + """
import time; T0 = time.perf_counter(); out = {}
import json
gc.disable()
import tif1, tif1.core, tif1.models, tif1.events, tif1.session_lookahead
out["tif1_modules"] = (time.perf_counter() - T0) * 1e3
import tif1.ergast.stats, tif1.ergast.router, tif1.ergast.structure, tif1.plotting_constants
out["in_process"] = (time.perf_counter() - T0) * 1e3
out["ergast_modules"] = out["in_process"] - out["tif1_modules"]
gc.enable()
"""
)
TREE_ARMS = ("modules", "script", "split", "mech")
ARMS = {
    "python": "pass",
    "pandas": "import pandas",
    "pandas_gc": GC_IMPORT,
    "bytes": BYTES,
    "modules": MODULES + DUMP,
    "script": SCRIPT % "" + DUMP,
    "split": SCRIPT % WRAP + DUMP,
    "mech": SCRIPT % "" + MECH + DUMP,
}


def main() -> None:
    """Run the arms and print the medians."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=9)
    parser.add_argument("--arms", default=",".join(ARMS))
    parser.add_argument("--trees", default="tree=" + os.environ.get("PYTHONPATH", ""))
    args = parser.parse_args()
    trees = dict(item.split("=", 1) for item in args.trees.split(","))
    arms = [
        f"{arm}@{tree}" if arm in TREE_ARMS else arm
        for arm in args.arms.split(",")
        for tree in (trees if arm in TREE_ARMS else ("",))
    ]
    walls: dict[str, list[float]] = {name: [] for name in arms}
    parts: dict[str, dict[str, list[float]]] = {name: {} for name in arms}
    for i in range(args.rounds + 1):
        for name in arms if i % 2 else reversed(arms):
            arm, _, tree = name.partition("@")
            extra = ["--split"] if arm == "split" else []
            env = dict(os.environ, PYTHONPATH=trees[tree]) if tree else os.environ
            t = time.perf_counter()
            r = subprocess.run(
                [sys.executable, "-c", ARMS[arm], *extra],
                capture_output=True,
                text=True,
                env=env,
                check=False,
            )
            wall = (time.perf_counter() - t) * 1000
            if r.returncode:
                raise SystemExit(f"{name}: {r.stderr[-900:]}")
            if not i:  # the first round only warms files
                continue
            walls[name].append(wall)
            if r.stdout.strip():
                out = json.loads(r.stdout.strip().splitlines()[-1])
                if "in_process" in out:
                    out["start_and_exit"] = wall - out["in_process"]
                for key, value in out.items():
                    parts[name].setdefault(key, []).append(value)
    for name in arms:
        w = walls[name]
        print(f"{name:18} wall median {statistics.median(w):7.1f}  min {min(w):7.1f}")
        for key, values in parts[name].items():
            print(
                f"    {key:22} {statistics.median(values):7.2f}  min {min(values):7.2f}  max {max(values):7.2f}"
            )


if __name__ == "__main__":
    main()
