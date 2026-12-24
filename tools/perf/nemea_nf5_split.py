"""One fastest lap with telemetry: the floor of the script and where the gap to it goes.

Fresh processes, interleaved, offline, on the cache in TIF1_CACHE_DIR. Three kinds of arm:

- ``floor_import``: start Python and import the dataframe library.
- ``floor_lap``: the same, then read the laps row and the one telemetry payload the script reads,
  decompress both and parse the payload. It never imports tif1.
- one arm per ``--src name=path``: ``get_session`` + ``laps.pick_drivers("VER").pick_fastest()
  .get_telemetry()``, with a time per step. The parts of a run add up to its wall.

``--split`` also times the functions inside ``get_telemetry`` (the wrappers add about 1 us per call).
``--load`` calls ``session.load()`` first: that takes another path (the lazy driver rows).
``pick_to_tel`` is ``pick`` + ``fastest`` + ``telemetry``: judge a change on this sum, because
one-time pandas and pyarrow set-up moves between the three steps. ``shim`` is 1 when pyarrow's
pandas shim (``pyarrow.pandas_compat``, about 3-5 ms once per process) was loaded by the end.

Give the same tree twice under two names for an A/A arm. The first name is the control of the
"pairs won" column.

Usage (through tools/perf/heavy.py):
    TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true python tools/perf/nemea_nf5_split.py \
        --lib pandas --src control=<tree>/src --src candidate=<tree>/src [--rounds 8] [--split]
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import time
from collections import defaultdict
from pathlib import Path

FLOOR_READ = """
import sqlite3, lz4.frame, zstandard, orjson
c = sqlite3.connect('file:' + os.environ['TIF1_CACHE_DIR'] + '/cache.sqlite?mode=ro', uri=True)
c.execute('pragma mmap_size=2147418112')
W = " where year=2025 and gp='Bahrain%20Grand%20Prix' and session='Race'"
b = c.execute('select frame from ' + TABLE + W).fetchone()[0]
lz4.frame.decompress(b)
b = c.execute('select data from telemetry_cache' + W + " and driver='VER' and lap=29").fetchone()[0]
orjson.loads(zstandard.ZstdDecompressor().decompress(b))
"""


def child(lib: str, load: bool, split: bool, pick: str) -> None:
    """Run the script once and print the time of every part."""
    clock = time.perf_counter
    out: dict[str, float] = {"start": clock() - float(os.environ["NF5_SPAWNED"])}
    t = clock()
    import tif1

    out["import_tif1"] = clock() - t
    t = clock()
    session = tif1.get_session(2025, 4, "R", lib=lib)
    out["get_session"] = clock() - t  # with the import of the dataframe library
    if load:
        t = clock()
        session.load()
        out["load"] = clock() - t
    t = clock()
    laps = session.laps
    out["laps"] = clock() - t
    if split:
        _time_inner(out, lib)
    t = clock()
    laps = getattr(laps, pick)("VER")
    out["pick"] = clock() - t
    t = clock()
    lap = laps.pick_fastest()
    out["fastest"] = clock() - t
    t = clock()
    tel = lap.get_telemetry()
    out["telemetry"] = clock() - t
    assert len(tel) == 712
    out["pick_to_tel"] = out["pick"] + out["fastest"] + out["telemetry"]
    out["shim"] = float("pyarrow.pandas_compat" in sys.modules) / 1000
    out["end"] = clock()
    print("@@" + json.dumps(out))


def _time_inner(out: dict[str, float], lib: str) -> None:
    from tif1 import cache, core
    from tif1.core_utils import helpers

    targets = [
        (cache, "_decode_sqlite_value"),
        (cache, "decode_one_telemetry_payload"),
        (cache.Cache, "get_telemetry"),
        (core.Session, "_lap_clock"),
        (core, "_create_telemetry_df"),
        (core.Session, "_session_telemetry"),
    ]
    if lib == "pandas":
        from tif1.core_utils import pandas_blocks

        targets += [(helpers, "_driver_ahead_from_codes"), (pandas_blocks, "_direct_blocks_ok")]
    for owner, name in targets:
        real = getattr(owner, name)

        def timed(*args, _real=real, _name=name, **kwargs):
            begin = time.perf_counter()
            try:
                return _real(*args, **kwargs)
            finally:
                key = f"  tel.{_name.strip('_')}"
                out[key] = out.get(key, 0.0) + time.perf_counter() - begin

        setattr(owner, name, timed)


def _run(command: list[str], src: str | None) -> dict[str, float]:
    env = dict(os.environ, TIF1_OFFLINE_MODE="true")
    if src:
        env["PYTHONPATH"] = str(Path(src).resolve())
    begin = time.perf_counter()
    env["NF5_SPAWNED"] = repr(begin)
    proc = subprocess.run(
        [sys.executable, *command], capture_output=True, text=True, env=env, check=False
    )
    done = time.perf_counter()
    if proc.returncode:
        raise SystemExit(f"{command[:2]} ({src}): {proc.stderr[-900:]}")
    parts: dict[str, float] = {"wall": done - begin}
    line = next((x[2:] for x in proc.stdout.splitlines() if x.startswith("@@")), None)
    if line is not None:
        parts |= json.loads(line)
        parts["exit"] = done - parts.pop("end")
    return {name: seconds * 1000 for name, seconds in parts.items()}


def main() -> None:
    """Run the arms interleaved and print the medians."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--lib", default="pandas", choices=["pandas", "polars"])
    parser.add_argument("--src", action="append", default=[], metavar="NAME=PATH")
    parser.add_argument("--rounds", type=int, default=8)
    parser.add_argument("--load", action="store_true")
    parser.add_argument("--split", action="store_true")
    parser.add_argument("--pick", default="pick_drivers", choices=["pick_drivers", "pick_driver"])
    parser.add_argument("--no-floor", action="store_true")
    parser.add_argument("--out")
    args = parser.parse_args()
    if args.child:
        child(args.lib, args.load, args.split, args.pick)
        return
    table = "laps_frames" if args.lib == "pandas" else "laps_frames_pl"
    flags = [flag for flag in ("load", "split") if getattr(args, flag)]
    script = [__file__, "--child", "--lib", args.lib, "--pick", args.pick]
    script += [f"--{flag}" for flag in flags]
    arms: dict[str, tuple[list[str], str | None]] = {}
    if not args.no_floor:
        head = f"import os, {args.lib}\nTABLE = '{table}'\n"
        arms["floor_import"] = (["-c", head], None)
        arms["floor_lap"] = (["-c", head + FLOOR_READ], None)
    sources = [item.partition("=")[::2] for item in args.src]
    arms |= {name: (script, path) for name, path in sources}
    runs: dict[str, list[dict[str, float]]] = defaultdict(list)
    for i in range(args.rounds + 1):
        for name in arms if i % 2 else reversed(arms):
            parts = _run(*arms[name])
            if i:  # the first round only warms the files
                runs[name].append(parts)
    names = list(runs)
    keys = list(dict.fromkeys(key for name in names for key in runs[name][-1]))
    first = sources[0][0] if sources else None
    print(f"[{args.lib}] rounds {args.rounds} {' '.join(flags)}: median ms (pairs won)")
    print(" " * 32 + "".join(f"{name:>18}" for name in names))
    result: dict[str, dict[str, float]] = {}
    for key in keys:
        row = f"{key:32}"
        for name in names:
            values = [r[key] for r in runs[name] if key in r]
            if not values:
                row += " " * 18
                continue
            median = statistics.median(values)
            result.setdefault(name, {})[key] = round(median, 2)
            won = ""
            if first and name != first and name in dict(sources):
                pairs = zip(runs[first], runs[name], strict=True)
                won = f" ({sum(b.get(key, 0) < a.get(key, 0) for a, b in pairs)})"
            row += f"{median:.2f}{won}".rjust(18)
        print(row)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as handle:
            json.dump({"lib": args.lib, "flags": flags, "medians": result}, handle, indent=1)
            handle.write("\n")


if __name__ == "__main__":
    main()
