"""Mycenae M15: interleaved control/candidate A/B of a short ``get_fastest_laps_tels`` script.

Every run is a fresh offline process: ``get_session``, ``load()`` and ``laps``
(``--shape load``) or nothing (``--shape raw``), then the query twice, a
three-driver query, and an array read of the result (``to_numpy``: shows an
import that only moved). Prints the medians and the pairs the candidate won.

    python tools/perf/heavy.py --exclusive-name M15 -- python tools/perf/mycenae_m15_ab.py \
        --control-src <control>/src --candidate-src <tree>/src --lib polars --shape load
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path


def child(lib: str, shape: str, ident: str) -> None:
    out = {}

    def step(name, fn):
        t = time.perf_counter()
        r = fn()
        out[name] = (time.perf_counter() - t) * 1000
        return r

    import tif1

    s = tif1.get_session(2025, 4, ident, lib=lib)
    if shape == "load":
        s.load()
        s.laps  # noqa: B018
    tel = step("first", s.get_fastest_laps_tels)
    step("second", s.get_fastest_laps_tels)
    step("three_drivers", lambda: s.get_fastest_laps_tels(drivers=["VER", "NOR", "LEC"]))
    step("to_numpy", lambda: tel["Speed"].to_numpy().max())
    print("@@" + json.dumps(out))


def run(src: str, a: argparse.Namespace) -> dict:
    env = dict(os.environ, PYTHONPATH=str(Path(src).resolve()), TIF1_OFFLINE_MODE="true")
    command = [sys.executable, __file__, "--child", "--lib", a.lib, "--shape", a.shape]
    start = time.perf_counter()
    done = subprocess.run(
        [*command, "--session", a.session], capture_output=True, text=True, env=env, check=False
    )
    wall = (time.perf_counter() - start) * 1000
    line = next((x[2:] for x in done.stdout.splitlines() if x.startswith("@@")), None)
    if line is None:
        raise RuntimeError(done.stderr[-1500:])
    return {**json.loads(line), "wall": wall}


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--child", action="store_true")
    p.add_argument("--control-src")
    p.add_argument("--candidate-src")
    p.add_argument("--lib", default="pandas")
    p.add_argument("--shape", default="load", choices=["load", "raw"])
    p.add_argument("--session", default="R")
    p.add_argument("--pairs", type=int, default=8)
    p.add_argument("--out")
    a = p.parse_args()
    if a.child:
        child(a.lib, a.shape, a.session)
        return
    arms = {"control": a.control_src, "candidate": a.candidate_src}
    runs: dict[str, list[dict]] = {arm: [] for arm in arms}
    for src in arms.values():  # one discarded run per arm: byte code and page cache
        run(src, a)
    for i in range(a.pairs):
        for arm in list(arms) if i % 2 == 0 else list(arms)[::-1]:
            runs[arm].append(run(arms[arm], a))
    table = {}
    print(f"== {a.lib} {a.session} {a.shape}: control -> candidate ms (pairs won of {a.pairs})")
    for step in runs["control"][0]:
        x, y = ([r[step] for r in runs[arm]] for arm in arms)
        won = sum(c < b for b, c in zip(x, y, strict=True))
        table[step] = [round(statistics.median(x), 1), round(statistics.median(y), 1), won]
        print(f"  {step:14} {table[step][0]:8} -> {table[step][1]:8}  {won}")
    if a.out:
        Path(a.out).write_text(json.dumps(table, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
