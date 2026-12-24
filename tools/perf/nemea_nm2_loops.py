"""NM2: loops over the drivers' merged telemetry, in fresh processes, interleaved arms.

Arms are ``name=src[:steps]``; ``steps`` overrides ``cache._ROW_WALK_MIN_STEPS`` where the
tree has it. Workloads: ``all`` (every driver in order), ``two`` / ``three`` (the first ones
in order), ``pick`` (VER, LEC, NOR, PIA: not in order), ``reverse``. Prints the medians of the
phase, the process wall and the peak RSS, and the pairs each arm won against the first one.

Usage: TIF1_CACHE_DIR=... python tools/perf/nemea_nm2_loops.py --arms a=<src>,b=<src>:1 \
    [--lib pandas] [--rounds 8] [--workloads all,two]
"""

import argparse
import json
import os
import resource
import statistics
import subprocess
import sys
import time
from pathlib import Path


def child(workload: str, lib: str, steps: str) -> None:
    import tif1
    from tif1 import cache

    if steps and hasattr(cache, "_ROW_WALK_MIN_STEPS"):
        cache._ROW_WALK_MIN_STEPS = int(steps)
    session = tif1.get_session(2025, 4, "R", lib=lib)
    session.load()
    order = list(session.drivers)
    drivers = {
        "all": order,
        "two": order[:2],
        "three": order[:3],
        "four": order[:4],
        "five": order[:5],
        "seven": order[:7],
        "ten": order[:10],
        "pick": ["VER", "LEC", "NOR", "PIA"],
        "reverse": order[::-1],
    }[workload]
    start = time.perf_counter()
    rows = [len(session.car_data[d]) for d in drivers]
    phase = (time.perf_counter() - start) * 1000
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    print(json.dumps({"phase": phase, "rss_mb": peak, "rows": sum(rows)}))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--child", nargs=3)
    parser.add_argument("--arms", default="")
    parser.add_argument("--lib", default="pandas")
    parser.add_argument("--rounds", type=int, default=8)
    parser.add_argument("--workloads", default="all,two,three,pick")
    args = parser.parse_args()
    if args.child:
        child(*args.child)
        return
    arms = {}
    for spec in args.arms.split(","):
        name, _, rest = spec.partition("=")
        src, _, steps = rest.partition(":")
        arms[name] = (str(Path(src).resolve()), steps)
    for workload in args.workloads.split(","):
        runs: dict[str, list[dict]] = {name: [] for name in arms}
        for i in range(args.rounds):
            for name in list(arms) if i % 2 == 0 else reversed(list(arms)):
                src, steps = arms[name]
                env = dict(os.environ, PYTHONPATH=src, TIF1_OFFLINE_MODE="true")
                cmd = [sys.executable, __file__, "--child", workload, args.lib, steps]
                start = time.perf_counter()
                out = subprocess.run(cmd, capture_output=True, text=True, check=True, env=env)
                record = json.loads(out.stdout.strip().splitlines()[-1])
                record["wall"] = (time.perf_counter() - start) * 1000
                runs[name].append(record)
        print(f"== {workload} [{args.lib}] medians of {args.rounds} (pairs won against the first)")
        base = next(iter(runs.values()))
        for name, records in runs.items():
            med = {k: round(statistics.median(r[k] for r in records), 1) for k in records[0]}
            won = {
                k: sum(r[k] < b[k] for r, b in zip(records, base, strict=True))
                for k in ("phase", "wall")
            }
            print(f"  {name:12} {med} won {won}", flush=True)


if __name__ == "__main__":
    main()
