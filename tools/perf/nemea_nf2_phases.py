"""Nemea NF2: the warm polars script `get_session` + `laps` + `results` against its floor.

The floor never imports tif1: it starts Python, imports polars and the codecs, reads the same four
cache rows, decompresses them and decodes them (`floor`). tif1 imports polars with the cyclic GC suspended
(Naxos N10) and freezes the collector at exit, ~30 ms less than a plain `import polars` script, so the
floor does both; the `polars_plain` arm is what a user's own import costs. Every arm runs in fresh interleaved
processes. Reports: wall and CPU (user + system) per arm, and the phases of the tif1 script with polars
imported first (start, polars, import, get_session, laps, results, exit), which add up to its wall.
`own` is import + get_session + laps + results: tif1's part, without the noise of the polars import.
Read `own` and the CPU for a change of a few ms: the wall moves by 100 ms with the load.

Usage: TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true python tools/perf/nemea_nf2_phases.py \
    --src control=<tree>/src --src candidate=<tree>/src [--rounds 15] [--pairs-only | --parts]
"""

import argparse
import itertools
import json
import os
import statistics
import subprocess
import sys
import time

POLARS = """
import atexit, gc
gc.disable(); import polars; gc.freeze(); gc.unfreeze(); gc.enable()
atexit.register(gc.freeze)
"""
FLOOR = (
    POLARS
    + """
import os, sqlite3, pickle, orjson, lz4.frame, zstandard
c = sqlite3.connect('file:' + os.environ['TIF1_CACHE_DIR'] + '/cache.sqlite?mode=ro', uri=True)
gp = 'Bahrain%20Grand%20Prix'
row = c.execute("select frame from laps_frames_pl where year=2025 and gp=? and session='Race'", (gp,))
frame = pickle.loads(lz4.frame.decompress(row.fetchone()[0]))
un = zstandard.ZstdDecompressor().decompress
for key in ('stats/2025/events.json', 'stats/2025/bahrain-grand-prix/results.json',
            '2025/' + gp + '/Race/drivers.json'):
    orjson.loads(un(c.execute('select data from cache where key=?', (key,)).fetchone()[0]))
"""
)
SCRIPT = """
import time; T = time.monotonic; t = [T()]
import gc; gc.disable(); import polars; gc.freeze(); gc.unfreeze(); gc.enable(); t.append(T())
import tif1; t.append(T())
s = tif1.get_session(2025, 4, 'R', lib='polars'); t.append(T())
s.laps; t.append(T())
s.results; t.append(T())
print(*t, flush=True)
"""
PLAIN = "import tif1\ns = tif1.get_session(2025, 4, 'R', lib='polars')\ns.laps; s.results"
PARTS = """
import gc; gc.disable(); import polars; gc.freeze(); gc.unfreeze(); gc.enable()
import _frozen_importlib as fi, _frozen_importlib_external as fe, json, time
T = time.perf_counter; acc = {}; stack = []
def timed(label, fn):  # exclusive time: a nested part is not counted in its parent
    def run(*a, **k):
        name = label(*a) if callable(label) else label
        t = T(); stack.append(0.0)
        try: return fn(*a, **k)
        finally:
            d = T() - t; acc[name] = acc.get(name, 0.0) + d - stack.pop()
            if stack: stack[-1] += d
    return run
def owner(name, *_):
    top = name.partition('.')[0].lstrip('_')
    return 'tif1 modules: find + run bodies' if top == 'tif1' else 'import ' + top
fi._find_and_load = timed(owner, fi._find_and_load)
fe.SourceLoader.get_code = timed('read + unmarshal bytecode', fe.SourceLoader.get_code)
def script():
    import tif1
    import tif1.cache as c, tif1.core as core, tif1.events as ev, tif1.core_utils.ergast_results as er
    def wrap(o, n, label): setattr(o, n, timed(label, getattr(o, n)))
    wrap(ev, '_load_vendored_f1schedule_year', 'schedule of the season')
    wrap(c.Cache, '_init_sqlite', 'open SQLite')
    wrap(c.Cache, 'get_laps_frame', 'laps row: read, decompress, decode')
    wrap(c.Cache, '_get_json', 'results rows: read, decompress, decode')
    wrap(er, 'merge_ergast_rows', 'results: merge')
    wrap(er, 'finalize_results_frame_polars', 'results: frame')
    s = tif1.get_session(2025, 4, 'R', lib='polars'); s.laps; s.results
timed('everything else', script)()
print(json.dumps({k: v * 1000 for k, v in acc.items()}))
"""
PHASES = ("start", "polars", "import", "get_session", "laps", "results", "exit")


def run(code: str, src: str) -> tuple[float, float, list[float]]:
    """Wall ms, CPU ms and the phase durations of one fresh process."""
    env = {**os.environ, "PYTHONPATH": src}
    t0 = time.monotonic()
    with subprocess.Popen(
        [sys.executable, "-c", code], stdout=subprocess.PIPE, text=True, env=env
    ) as p:
        out = p.stdout.read() if p.stdout else ""
        _, status, usage = os.wait4(p.pid, 0)
        t1 = time.monotonic()
        p.returncode = os.waitstatus_to_exitcode(status)
    if p.returncode:
        raise SystemExit(f"exit {p.returncode}: {code[:200]}")
    edges = [t0, *(float(x) for x in out.split()), t1]
    parts = [(b - a) * 1000 for a, b in itertools.pairwise(edges)]
    return (t1 - t0) * 1000, (usage.ru_utime + usage.ru_stime) * 1000, parts


def parts(src: str, rounds: int) -> dict[str, float]:
    """Median ms of every named part of `own`, exclusive of the parts nested in it."""
    runs: list[dict[str, float]] = []
    for _ in range(rounds + 1):
        out = subprocess.run(
            [sys.executable, "-c", PARTS],
            capture_output=True,
            text=True,
            check=True,
            env={**os.environ, "PYTHONPATH": src},
        ).stdout
        runs.append(json.loads(out))
    names = {name for r in runs for name in r}
    return {name: statistics.median(r.get(name, 0.0) for r in runs[1:]) for name in names}


def versus(label: str, base: list[float], other: list[float]) -> str:
    pairs = list(zip(base, other, strict=True))
    delta = statistics.median(b - a for a, b in pairs)
    return f"{label} {sum(b < a for a, b in pairs)}/{len(pairs)} {delta:+.2f} ms"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--src", action="append", required=True, help="name=path of a tree's src")
    parser.add_argument("--rounds", type=int, default=15)
    parser.add_argument("--pairs-only", action="store_true", help="skip the floor arms")
    parser.add_argument("--parts", action="store_true", help="split `own` into named parts instead")
    args = parser.parse_args()
    trees = dict(item.split("=", 1) for item in args.src)
    if args.parts:
        tables = {name: parts(src, args.rounds) for name, src in trees.items()}
        print(f"{'part (median ms)':44}", *(f"{name:>10}" for name in tables))
        base_parts = next(iter(tables.values()))
        for name in sorted(set().union(*tables.values()), key=lambda n: -base_parts.get(n, 0.0)):
            print(f"{name:44}", *(f"{t.get(name, 0.0):10.2f}" for t in tables.values()))
        print(f"{'sum':44}", *(f"{sum(t.values()):10.2f}" for t in tables.values()))
        return
    first = next(iter(trees.values()))
    arms = (
        {}
        if args.pairs_only
        else {
            "python": ("pass", first),
            "polars_plain": ("import polars", first),
            "polars": (POLARS, first),
            "floor": (FLOOR, first),
        }
    )
    arms |= {f"script:{n}": (PLAIN, p) for n, p in trees.items()}
    arms |= {f"phases:{n}": (SCRIPT, p) for n, p in trees.items()}
    data: dict[str, list[tuple[float, float, list[float]]]] = {name: [] for name in arms}
    for i in range(args.rounds + 1):
        for name in arms if i % 2 else reversed(arms):
            result = run(*arms[name])
            if i:  # the first round only warms files
                data[name].append(result)
    for name, rows in data.items():
        wall, cpu = [r[0] for r in rows], [r[1] for r in rows]
        print(
            f"{name:20} wall {statistics.median(wall):7.1f} min {min(wall):7.1f}"
            f"   cpu {statistics.median(cpu):7.1f} min {min(cpu):7.1f}"
        )
    own = {n: [sum(r[2][2:6]) for r in data[f"phases:{n}"]] for n in trees}
    for name in trees:
        rows = data[f"phases:{name}"]
        cells = (
            f"{p} {statistics.median(r[2][k] for r in rows):.1f}/{min(r[2][k] for r in rows):.1f}"
            for k, p in enumerate(PHASES)
        )
        print(
            f"{name:12}",
            "  ".join(cells),
            f" own {statistics.median(own[name]):.2f}/{min(own[name]):.2f}",
        )
    base = next(iter(trees))
    for name in list(trees)[1:]:
        a, b = data[f"script:{base}"], data[f"script:{name}"]
        c, d = data[f"phases:{base}"], data[f"phases:{name}"]
        print(
            f"{name} against {base} (pairs won, paired median):",
            versus("own", own[base], own[name]),
            versus("script wall", [r[0] for r in a], [r[0] for r in b]),
            versus("script cpu", [r[1] for r in a], [r[1] for r in b]),
            versus("phases cpu", [r[1] for r in c], [r[1] for r in d]),
            sep="  ",
        )


if __name__ == "__main__":
    main()
