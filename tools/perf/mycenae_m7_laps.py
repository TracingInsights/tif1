"""Mycenae M7: interleaved A/B of a polars session whose laps are built from payloads.

Every run is a fresh offline interpreter on its own copy of a small cache that
holds the session payloads but no polars laps frame row (``--make-cache`` copies
one from a primed cache, without telemetry), so ``Session.laps`` runs the build
that cold modern sessions and every Ergast-only season run. The arms alternate
ABAB/BABA. ``--trace`` prints the query plans each step collects, ``--parity``
compares the frames of both arms. A session is ``year:round:identifier`` plus
an optional flow: ``laps`` (default), ``load`` (``load(telemetry=False)`` first,
with weather and messages) or ``driver`` (``get_driver(code).laps`` alone).

    python tools/perf/mycenae_m7_laps.py --make-cache primed.sqlite small.sqlite
    python tools/perf/mycenae_m7_laps.py --cache small.sqlite \
        --control-src ../control/src --candidate-src src --pairs 8 --out ab.json

Run it through tools/perf/heavy.py. An Ergast-only session must be in the small
cache: prime it with ``--prime`` (online) first.
"""

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
import traceback
from pathlib import Path

SESSIONS = ("2025:4:R", "2025:4:Q", "2025:2:S", "2010:14:R", "1998:6:R")


def make_cache(src: str, dst: str) -> None:
    """Copy the payload tier of an idle primed cache; frames and telemetry stay behind."""
    old = sqlite3.connect(f"file:{src}?mode=ro&immutable=1", uri=True)
    new = sqlite3.connect(dst)
    new.execute(f"PRAGMA user_version={old.execute('PRAGMA user_version').fetchone()[0]}")
    for name, kind, sql in old.execute(
        "SELECT name, type, sql FROM sqlite_master WHERE sql IS NOT NULL"
    ).fetchall():
        new.execute(sql)
        if kind == "table" and name in ("cache", "missing_payloads"):
            rows = old.execute(f"SELECT * FROM {name}").fetchall()
            if rows:
                marks = ",".join("?" * len(rows[0]))
                new.executemany(f"INSERT INTO {name} VALUES ({marks})", rows)
    new.commit()
    new.close()


def _digest(frame) -> dict:
    import polars as pl

    # rows() cuts nanoseconds to microseconds: hash the integers.
    columns = [
        (c.cast(pl.Int64) if c.dtype.is_temporal() else c).to_list() for c in frame.get_columns()
    ]
    return {
        "type": type(frame).__name__,
        "shape": list(frame.shape),
        "schema": [f"{name}:{dtype}" for name, dtype in frame.schema.items()],
        "chunks": frame.n_chunks(),
        "sha": hashlib.sha256(repr(columns).encode()).hexdigest(),
    }


def child(spec: str, *, trace: bool, digest: bool) -> None:
    start = time.perf_counter()
    import tif1

    phases: dict = {"import": (time.perf_counter() - start) * 1000}
    plans: list = []
    current = [""]

    def step(name, fn):
        current[0] = name
        began = time.perf_counter()
        value = fn()
        phases[name] = (time.perf_counter() - began) * 1000
        return value

    year, rnd, ident, *rest = spec.split(":")
    flow = rest[0] if rest else "laps"
    session = step(
        "get_session", lambda: tif1.get_session(int(year), int(rnd), ident, lib="polars")
    )
    if trace:
        import polars as pl

        original = pl.LazyFrame._collect_eager

        def spy(self, *args, **kwargs):
            began = time.perf_counter()
            try:
                return original(self, *args, **kwargs)
            finally:
                where = next(
                    (
                        f"{Path(f.filename).name}:{f.lineno} {f.name}"
                        for f in reversed(traceback.extract_stack())
                        if "src/tif1/" in f.filename
                    ),
                    "?",
                )
                plans.append([current[0], where, round((time.perf_counter() - began) * 1000, 2)])

        pl.LazyFrame._collect_eager = spy
    frames: dict = {}
    if flow == "driver":
        codes = [row["driver"] for row in session._driver_rows()][: 5 if digest else 1]
        for code in codes:
            frames[code] = step(f"laps_{code}", lambda c=code: session.get_driver(c).laps)
            if not frames[code].height:
                raise RuntimeError(f"{spec}: no laps for {code}")
    else:
        if flow == "load":
            step("load", lambda: session.load(telemetry=False))
        laps = frames["laps"] = step("laps", lambda: session.laps)
        frames["results"] = step("results", lambda: session.results)
        step("drivers", lambda: session.drivers)
        step("pick_driver", lambda: laps.pick_drivers(laps["Driver"][0]))
        step("pick_fastest", lambda: laps.pick_fastest())
        if flow == "load":
            frames["weather"] = step("weather", lambda: session.weather_data)
            frames["messages"] = step("messages", lambda: session.race_control_messages)
    phases["total"] = (time.perf_counter() - start) * 1000
    out: dict = {"phases": phases, "plans": plans}
    out["mods"] = [m for m in ("pandas", "numpy", "pyarrow") if m in sys.modules]
    if digest:
        out["digest"] = {name: _digest(frame) for name, frame in frames.items()}
    print("@@" + json.dumps(out))


def run(src: str, cache: str, spec: str, *flags: str) -> dict:
    """One fresh interpreter on a throwaway copy of the small cache."""
    with tempfile.TemporaryDirectory(prefix="m7-") as folder:
        shutil.copyfile(cache, Path(folder) / "cache.sqlite")
        env = dict(
            os.environ,
            PYTHONPATH=str(Path(src).resolve()),
            TIF1_CACHE_DIR=folder,
            TIF1_OFFLINE_MODE="true",
        )
        began = time.perf_counter()
        proc = subprocess.run(
            [sys.executable, __file__, "--child", spec, *flags],
            capture_output=True,
            text=True,
            env=env,
            check=False,
        )
        wall = (time.perf_counter() - began) * 1000
    line = next((x[2:] for x in proc.stdout.splitlines() if x.startswith("@@")), None)
    if line is None:
        raise RuntimeError(f"{spec} ({src}): {proc.stderr[-2000:]}")
    out = json.loads(line)
    out["phases"]["wall"] = wall
    return out


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--child")
    parser.add_argument("--trace", action="store_true")
    parser.add_argument("--digest", action="store_true")
    parser.add_argument("--parity", action="store_true")
    parser.add_argument("--make-cache", nargs=2)
    parser.add_argument("--prime", action="store_true")
    parser.add_argument("--cache")
    parser.add_argument("--control-src")
    parser.add_argument("--candidate-src")
    parser.add_argument("--pairs", type=int, default=8)
    parser.add_argument("--sessions", default=",".join(SESSIONS))
    parser.add_argument("--out")
    args = parser.parse_args()
    if args.child:
        child(args.child, trace=args.trace, digest=args.digest)
        return
    if args.make_cache:
        make_cache(*args.make_cache)
        return
    specs = args.sessions.split(",")
    if args.prime:  # online, into TIF1_CACHE_DIR
        for spec in specs:
            child(spec, trace=False, digest=True)
        return
    if args.trace:
        for spec in specs:
            out = run(args.candidate_src, args.cache, spec, "--trace")
            print(spec, {k: round(v, 1) for k, v in out["phases"].items()}, out["mods"])
            for plan in out["plans"]:
                print("   ", *plan)
        return
    arms = {"control": args.control_src, "candidate": args.candidate_src}
    summary: dict = {}
    for spec in specs:
        if args.parity:
            a, b = (run(src, args.cache, spec, "--digest")["digest"] for src in arms.values())
            bad = [key for key in a if a[key] != b.get(key)]
            summary[spec] = {"surfaces": len(a), "differing": bad}
            print(spec, summary[spec])
            continue
        runs: dict = {"control": [], "candidate": []}
        for i in range(args.pairs):
            for arm in ("control", "candidate") if i % 2 == 0 else ("candidate", "control"):
                runs[arm].append(run(arms[arm], args.cache, spec))
        table = {}
        for name in runs["control"][0]["phases"]:
            a = [r["phases"][name] for r in runs["control"]]
            b = [r["phases"][name] for r in runs["candidate"]]
            wins = sum(y < x for x, y in zip(a, b, strict=True))
            table[name] = [round(statistics.median(a), 1), round(statistics.median(b), 1), wins]
        summary[spec] = table
        print(f"== {spec} control -> candidate (pairs won of {args.pairs})")
        for name, (a, b, wins) in table.items():
            print(f"  {name:14} {a:8} -> {b:8}  {wins}")
    if args.out:
        Path(args.out).write_text(json.dumps(summary, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
